"""Open-loop collector load. Keep the closed-loop pipeline soak test separate."""
from __future__ import annotations

import argparse
import asyncio
import math
import os
import re
import time
from collections import Counter
from pathlib import Path
from time import monotonic_ns

import httpx

from adpulse.common import canonical, now_ms, read_jsonl, write_json
from adpulse.generator import generate

SECOND = 1_000_000_000
BATCH = 100


def templates(start_ms):
    # Encode normal traffic before the clock starts. Substitute only the generator's
    # delimited seed in IDs so each request gets distinct, internally linked events.
    result = []
    for seed in range(10000, 10064):
        events = generate(BATCH, seed, start_ms, "normal")["transport"][:BATCH]
        result.append(canonical(events).encode().replace(f"-{seed}-".encode(), b"-@-"))
    return result


def payload(samples, seed, index):
    key = f"{seed}-{index}"
    client_id = f"load-{key}"
    events = samples[index % len(samples)].replace(b"@", key.encode())
    return client_id, b'{"client_batch_id":"' + client_id.encode() + b'","events":' + events + b'}'


def classify(row, response):
    row["status"] = response.status_code
    if response.status_code != 202:
        return "rejected" if response.status_code == 503 else "http_error"
    try:
        ack = response.json()
        batch = ack["batch_id"]
        checksum = ack["manifest_sha256"]
        if (not isinstance(batch, str) or not batch or ack["client_batch_id"] != row["client_batch_id"]
                or not isinstance(checksum, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", checksum)
                or ack["accepted"] != BATCH or ack["receipt_ids"] != [f"{batch}:{i}" for i in range(BATCH)]):
            return "invalid_ack"
        row.update(batch_id=batch, manifest_sha256=checksum)
    except (ValueError, TypeError, KeyError):
        return "invalid_ack"
    return "ack"


async def send_one(client, body, row, timeout):
    async def trace(event, info):
        if event == "http11.send_request_headers.started":
            row["sent_ns"] = monotonic_ns()

    request = client.build_request("POST", "/v1/events", content=body,
                                   headers={"Content-Type": "application/json"}, extensions={"trace": trace})
    row["attempt_ns"] = monotonic_ns()
    try:
        async with asyncio.timeout(timeout):
            response = await client.send(request)
            row["end_ns"] = monotonic_ns()  # Entire body received, before validation.
    except (TimeoutError, httpx.TimeoutException):
        row.update(end_ns=monotonic_ns(), outcome="timeout")
    except httpx.HTTPError as exc:
        row.update(end_ns=monotonic_ns(), outcome="transport_error", error=type(exc).__name__)
    else:
        row["outcome"] = classify(row, response)


async def drive(client, config, samples, output):
    """Never wait for a response to make a slot due, even at the in-flight limit."""
    rate = config["rate"]
    start = config["start_ns"]
    slots = rate * (config["warmup"] + config["seconds"])
    active = 0

    async def dispatch(row, body):
        nonlocal active
        await send_one(client, body, row, config["timeout"])
        active -= 1
        output.write(canonical(row) + "\n")

    async with asyncio.TaskGroup() as tasks:
        for index in range(slots):
            due = start + index * SECOND // rate
            await asyncio.sleep(max(0, due - monotonic_ns()) / SECOND)
            client_id, body = payload(samples, config["seed"], index)
            row = dict(index=index, client_batch_id=client_id, due_ns=due, sent_ns=None)
            if active >= config["max_in_flight"] or monotonic_ns() >= config["stop_ns"]:
                row.update(end_ns=monotonic_ns(), outcome="client_limit" if active >= config["max_in_flight"]
                           else "missed_deadline")
                output.write(canonical(row) + "\n")
                continue
            active += 1
            tasks.create_task(dispatch(row, body))
        await asyncio.sleep(max(0, config["stop_ns"] - monotonic_ns()) / SECOND)


def distribution(values):
    ordered = sorted(values)
    if not ordered:
        return None
    return dict(mean=sum(ordered) / len(ordered), p50=ordered[math.ceil(0.50 * len(ordered)) - 1],
                p99=ordered[math.ceil(0.99 * len(ordered)) - 1], maximum=ordered[-1])


def transactions(trace, acks):
    # Join on server IDs, not time: a commit can straddle the warmup or drain boundary.
    expected = Counter(r["batch_id"] for r in acks)
    seen, selected = Counter(), []
    for txn in trace:
        if any(batch in expected for batch in txn["batch_ids"]):
            selected.append(txn)
            seen.update(txn["batch_ids"])
    total = sum(t["committed_ns"] - t["started_ns"] for t in selected)
    stages = {}
    for stage in ("begin_ns", "raw_flush_ns", "manifest_ns", "commit_ns"):
        values = [t[stage] for t in selected]
        stages[stage] = dict(duration=distribution(values), share=sum(values) / total if total else None)
    return dict(count=len(selected), missing_acks=sum((expected - seen).values()),
                repeated_ids=sum(n - 1 for n in seen.values()) + sum(n - 1 for n in expected.values()),
                requests=distribution([len(t["batch_ids"]) for t in selected]),
                events=distribution([t["events"] for t in selected]), stages=stages)


def summarize(config, rows, trace=None):
    rate, warmup, seconds = config["rate"], config["warmup"], config["seconds"]
    if sorted(r["index"] for r in rows) != list(range(rate * (warmup + seconds))):
        raise ValueError("Incomplete or duplicate arrival slots")
    begin = config["start_ns"] + warmup * SECOND
    window = [r for r in rows if r["due_ns"] >= begin]
    acks = [r for r in window if r["outcome"] == "ack"]
    completed = sum(r["outcome"] == "ack" and begin <= r["end_ns"] < config["stop_ns"] for r in rows)
    counts = Counter(r["outcome"] for r in window)
    sent = [r for r in window if r["sent_ns"] is not None]
    if any(r["sent_ns"] is None for r in acks):
        raise ValueError("Missing HTTP/1.1 send timestamp for an acknowledgement")
    report = dict(warmup_outcomes=Counter(r["outcome"] for r in rows if r["due_ns"] < begin),
                  scheduled=len(window), sent=len(sent), outcomes=counts,
                  sent_after_window=sum(r["sent_ns"] >= config["stop_ns"] for r in sent),
                  rejected_fraction=counts["rejected"] / len(window),
                  failure_fraction=(len(window) - len(acks)) / len(window),
                  ack_events_in_window=completed * BATCH, ack_events_per_second=completed * BATCH / seconds,
                  send_lag_ns=distribution([r["sent_ns"] - r["due_ns"] for r in sent]),
                  ack_latency_ns=distribution([r["end_ns"] - r["sent_ns"] for r in acks]))
    if trace is not None:
        report["transactions"] = transactions(trace, acks)
    return report


def process_ticks(pid):
    # Fields 14 and 15 of Linux process stat include all threads. A process
    # name in parentheses can contain spaces and closing parentheses.
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return int(fields[11]) + int(fields[12])


async def sample_cpu(pid, config):
    samples = []
    for target in (config["start_ns"] + config["warmup"] * SECOND, config["stop_ns"]):
        await asyncio.sleep(max(0, target - monotonic_ns()) / SECOND)
        try:
            ticks = process_ticks(pid)
        except OSError as exc:
            return dict(samples=samples, error=type(exc).__name__)
        samples.append(dict(target_ns=target, sampled_ns=monotonic_ns(), ticks=ticks))
    return dict(samples=samples, ticks_per_second=os.sysconf("SC_CLK_TCK"))


def cpu_cost(cpu, events):
    """Milliseconds of collector CPU per thousand ACKed events in the same window."""
    if not events or "error" in cpu:
        return None
    first, last = cpu["samples"]
    if any(abs(s["sampled_ns"] - s["target_ns"]) > 100_000_000 for s in cpu["samples"]):
        return None
    return (last["ticks"] - first["ticks"]) * 1_000_000 / (cpu["ticks_per_second"] * events)


async def run(args):
    directory = args.output
    directory.mkdir(parents=True, exist_ok=False)
    start_ms = now_ms() - 106_000
    samples = templates(start_ms)
    limits = httpx.Limits(max_connections=args.max_in_flight, max_keepalive_connections=args.max_in_flight)
    async with httpx.AsyncClient(base_url=args.url, limits=limits, timeout=None, trust_env=False) as client:
        with (directory / "requests.jsonl").open("x", buffering=1) as output:
            start = monotonic_ns()
            config = dict(rate=args.rate, warmup=args.warmup, seconds=args.seconds, seed=args.seed,
                          timeout=args.timeout, max_in_flight=args.max_in_flight, events_per_request=BATCH,
                          event_start_ms=start_ms, start_ns=start, start_utc_ns=time.time_ns(),
                          stop_ns=start + (args.warmup + args.seconds) * SECOND)
            write_json(directory / "config.json", config)
            load = drive(client, config, samples, output)
            if args.collector_pid:
                cpu, _ = await asyncio.gather(sample_cpu(args.collector_pid, config), load)
            else:
                await load
    trace = None
    if args.trace:
        trace = read_jsonl(args.trace) if args.trace.exists() else []
    report = summarize(config, read_jsonl(directory / "requests.jsonl"), trace)
    if args.trace:
        report["trace_file_missing"] = not args.trace.exists()
    if args.collector_pid:
        report.update(collector_cpu=cpu, cpu_ms_per_1000_events=cpu_cost(cpu, report["ack_events_in_window"]))
    write_json(directory / "summary.json", report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True, help="Collector base URL")
    parser.add_argument("--rate", required=True, type=int, help="Requests per second, 100 events each")
    parser.add_argument("--warmup", type=int, default=30)
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--seed", type=int, default=now_ms(), help="Unique ID namespace for the run")
    parser.add_argument("--max-in-flight", type=int, default=512)
    parser.add_argument("--timeout", type=float, default=5, help="Total HTTP attempt budget in seconds")
    parser.add_argument("--trace", type=Path, help="Collector transaction JSONL, one file per run")
    parser.add_argument("--collector-pid", type=int, help="Sample Linux collector user and system CPU ticks")
    parser.add_argument("--output", type=Path, required=True, help="A new directory")
    args = parser.parse_args()
    if (args.warmup < 0 or min(args.rate, args.seconds, args.max_in_flight, args.timeout) <= 0
            or not math.isfinite(args.timeout)):
        parser.error("Warmup must be nonnegative and rate, duration, limit and timeout must be positive")
    print(canonical(asyncio.run(run(args))))


if __name__ == "__main__":
    main()
