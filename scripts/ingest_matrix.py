"""Run one isolated unit of the replicated collector experiment from the repository root."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import signal
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path
from statistics import median

import requests
from confluent_kafka.admin import AdminClient, NewTopic

from adpulse.common import canonical, now_ms, read_jsonl, write_json
from scripts import ingest_faults as faults
from scripts import ingest_load as load

RATES = (20, 50, 100, 160, 240)
REPEATS = range(1, 6)
COLLECTOR = "0,2,4,6"
BROKERS = "16-21"
CLIENT = {22, 23}
URL = f"http://127.0.0.1:{faults.PORT}"


def plan():
    """Pair all modes on the same rate, repetition and payload seed."""
    for kind in ("fault", "drain"):
        for mode in faults.MODES:
            yield f"{kind}-{mode}", (mode,)
    for rate in RATES:
        for rep in REPEATS:
            yield f"rate-{rate}-{rep}", faults.MODES if rep % 2 else faults.MODES[::-1]


def configure(timed):
    allowed = os.sched_getaffinity(0)
    if timed:
        pool = set(range(8)) | set(range(16, 24))
        faults.require(allowed == pool, "start the unit in the reserved CPU set 0-7,16-23")
        os.environ.update(ADPULSE_CPUSET=BROKERS, ADPULSE_BROKER_CPUSET=BROKERS,
                          ADPULSE_COLLECTOR_CPUSET=COLLECTOR)
        os.sched_setaffinity(0, CLIENT)
    else:
        cpus = ",".join(map(str, sorted(allowed)))
        os.environ.update(ADPULSE_CPUSET=cpus, ADPULSE_BROKER_CPUSET=cpus, ADPULSE_COLLECTOR_CPUSET=cpus)
    os.environ.update(CLICKHOUSE_URL="http://127.0.0.1:27523", S3_ENDPOINT="http://127.0.0.1:27500")


@contextmanager
def lab(root, *, pipeline):
    """Reserve a new data directory. Only disposable broker logs are reclaimed."""
    faults.require(not root.exists() and not root.is_symlink(), "lab directory already used")
    faults.require(shutil.disk_usage(root.parent).free >= 215 * 2**30, "insufficient disk space")
    os.environ["ADPULSE_LAB_DIR"] = str(root)
    script = ["bash", "scripts/ingest_lab.sh"]
    try:
        subprocess.run([*script, "up" if pipeline else "brokers"], check=True)
        faults.lab_nodes(root)
        yield
    finally:
        if (root / "kafka").is_dir():
            # The teardown script checks the broker's bind source before Compose down.
            subprocess.run([*script, "down"], check=True)
            if not pipeline:
                for service in faults.NODES.values():
                    shutil.rmtree(root / service)


def create_topics():
    admin = AdminClient({"bootstrap.servers": faults.BOOTSTRAP})
    faults.until(lambda: set(admin.list_topics(timeout=15).brokers) == set(faults.NODES), "broker registration")
    topics = [NewTopic(name, num_partitions=3, replication_factor=3, config={"min.insync.replicas": "2"})
              for name in faults.INPUTS]
    for future in admin.create_topics(topics).values():
        future.result(30)
    return admin


def qualifies(report):
    """A round must meet both service limits and provide usable evidence."""
    trace = report["transactions"]
    return bool(report["ack_events_in_window"] and report["ack_latency_ns"] and report["send_lag_ns"]
                and report["ack_latency_ns"]["p99"] <= load.SECOND
                and report["failure_fraction"] < 0.01
                and report["send_lag_ns"]["p99"] <= 20_000_000
                and not report["trace_file_missing"] and not trace["missing_acks"]
                and not trace["repeated_ids"])


def cell(rows):
    """Summarize one mode at one offered rate. Never drop a bad repetition."""
    faults.require(len({(r["mode"], r["rate"]) for r in rows}) == 1
                   and sorted(r["repetition"] for r in rows) == list(REPEATS), "expected one complete cell")
    good = sum(qualifies(r) for r in rows)
    return dict(passing_rounds=good, sustainable=good == len(REPEATS),
                events_per_second=median(r["ack_events_per_second"] for r in rows))


def validate_unit(key, rows):
    modes = dict(plan())[key]
    if key.startswith("rate-"):
        _, rate, rep = key.split("-")
        faults.require([r["mode"] for r in rows] == list(modes)
                       and all(r["rate"] == int(rate) and r["repetition"] == int(rep)
                               and r["scheduled"] == int(rate) * 120
                               and sum(r["outcomes"].values()) == r["scheduled"]
                               and r["qualifies"] == qualifies(r) for r in rows), "incomplete rate unit")
    else:
        timed = key.startswith("drain-")
        cases = [1, 2] if timed else [3, 4, 5]
        faults.require([r["case"] for r in rows] == cases and all(
            r["mode"] == modes[0] and r["passed"] and (not timed or r["drain_ns"] > 0)
            and all(r[field] == 0 for field in ("missing_ack_events", "differences", "missing", "pending",
                                                 "duplicate_clean_events", "duplicate_business_keys"))
            for r in rows), "faults did not converge")


def capacity(folder, mode, rate, rep):
    folder.mkdir()
    with lab(folder / "lab", pipeline=False):
        admin = create_topics()
        with faults.collector(folder, mode, "opad-capacity") as child:
            leader = faults.require_quorum(admin)
            del admin
            if not rate:
                # Exercise real replicated writes and the trace join without collecting timings.
                client_id, body = load.payload(load.templates(now_ms() - 106_000), 700, 0)
                response = requests.post(URL + "/v1/events", data=body, timeout=30,
                                         headers={"Content-Type": "application/json"})
                row = {"client_batch_id": client_id}
                faults.require(load.classify(row, response) == "ack", "smoke ACK")
                trace = json.loads((folder / "commits.jsonl").read_text())
                faults.require(trace["batch_ids"] == [row["batch_id"]] and trace["events"] == 100, "smoke trace")
                return dict(mode=mode, smoke=True, accepted=100)
            args = argparse.Namespace(url=URL, rate=rate, warmup=30, seconds=120,
                                      max_in_flight=512, timeout=5, seed=2026121200000 + 10 * rate + rep,
                                      trace=folder / "commits.jsonl", collector_pid=child.pid,
                                      output=folder / "client")
            report = asyncio.run(load.run(args))
            return dict(mode=mode, rate=rate, repetition=rep, raw_leader=leader,
                        qualifies=qualifies(report), **report)


def run(key, folder):
    modes = ("A0",) if key == "smoke" else dict(plan())[key]
    timed = key.startswith(("rate-", "drain-"))
    configure(timed)
    folder.mkdir(parents=True)
    write_json(folder / "environment.json", dict(
        unit=key, modes=modes, kernel=os.uname().release, python=sys.version.split()[0],
        collector_cpus=os.environ["ADPULSE_COLLECTOR_CPUSET"], broker_cpus=os.environ["ADPULSE_BROKER_CPUSET"],
        client_cpus=sorted(os.sched_getaffinity(0)),
        revision=subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()))
    with (folder / "rows.jsonl").open("x", buffering=1) as rows:
        if key.startswith(("fault-", "drain-")):
            with lab(folder / "lab", pipeline=True):
                for case in ((1, 2) if timed else (3, 4, 5)):
                    faults.run(folder / "lab", modes[0], case, timed, rows)
        else:
            rate, rep = map(int, key.split("-")[1:]) if timed else (0, 0)
            for mode in modes:
                print(f"{key} {mode}", flush=True)
                try:
                    result = capacity(folder / mode, mode, rate, rep)
                except Exception as exc:
                    # A failed collection is never silently replaced by a faster successful round.
                    result = dict(mode=mode, rate=rate, repetition=rep, qualifies=False, error=type(exc).__name__)
                    rows.write(canonical(result) + "\n")
                    raise
                rows.write(canonical(result) + "\n")
    if key != "smoke":
        validate_unit(key, read_jsonl(folder / "rows.jsonl"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("unit", choices=["plan", "smoke", *dict(plan())])
    parser.add_argument("output", type=Path, nargs="?", help="New attempt directory")
    args = parser.parse_args()
    if args.unit == "plan":
        for key, modes in plan():
            print(key, *modes)
        return
    if not args.output:
        parser.error("specify a fresh output directory")

    def stop(signum, frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, stop)
    run(args.unit, args.output.resolve())


if __name__ == "__main__":
    main()
