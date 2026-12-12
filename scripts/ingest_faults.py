"""Small, destructive collector drills on the isolated ingest lab only."""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
from time import monotonic_ns

import requests
from confluent_kafka import Consumer, KafkaError, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource, ResourceType

from adpulse.archive import S3Objects
from adpulse.archive_index import ArchiveIndex
from adpulse.common import canonical, digest, now_ms, read_jsonl, write_json
from adpulse.generator import generate
from adpulse.reconciliation import run as reconcile
from adpulse.storage import ClickHouse

BOOTSTRAP = "127.0.0.1:27592,127.0.0.1:27594,127.0.0.1:27595"
INPUTS = ("adpulse.raw", "adpulse.receipts")
NODES = {1: "kafka", 2: "broker-2", 3: "broker-3"}
MODES = ("A0", "A", "B2", "B4", "B8", "C", "D")
PORT = 27588


def require(ok, why):
    if not ok:
        raise RuntimeError(why)


def until(check, label, timeout=120, delay=1):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        remaining = deadline - time.monotonic()
        if remaining < 0:
            break
        if result:
            return result
        time.sleep(min(delay, remaining))
    raise TimeoutError(label)


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=60).strip()


def lab_nodes(root):
    ids = {}
    for i, service in NODES.items():
        item = json.loads(docker("inspect", f"opad-{service}-1"))[0]
        labels = item["Config"]["Labels"]
        require(labels.get("com.docker.compose.project") == "opad"
                and labels.get("com.docker.compose.service") == service
                and item["State"]["Running"]
                and any(m["Type"] == "bind" and m["Destination"] == "/var/lib/kafka/data"
                        and m["Source"] == str(root / service) for m in item["Mounts"]), "wrong lab")
        ids[i] = item["Id"]
    return ids


def topology(admin):
    meta = admin.list_topics(timeout=15)
    topics = (*INPUTS, "__transaction_state")
    if not set(topics) <= meta.topics.keys():
        return None
    parts = {t: meta.topics[t].partitions for t in topics}
    if (any(len(parts[t]) != 3 for t in INPUTS) or not parts["__transaction_state"]
            or any(p.leader not in NODES or set(p.isrs) != set(NODES) or set(p.replicas) != set(NODES)
                   for entries in parts.values() for p in entries.values())):
        return None
    return parts[INPUTS[0]][0].leader


def require_quorum(admin):
    leader = until(lambda: topology(admin), "all replicas")
    configs = [ConfigResource(ResourceType.TOPIC, t) for t in (*INPUTS, "__transaction_state")]
    for future in admin.describe_configs(configs).values():
        require(future.result(30)["min.insync.replicas"].value == "2", "expected min ISR 2")
    return leader


def coordinator(node, txid):
    info = docker("exec", node, "/opt/kafka/bin/kafka-transactions.sh", "--bootstrap-server", "localhost:9092",
                  "describe", "--transactional-id", txid)
    header, row = info.splitlines()[-2:]
    fields = dict(zip(header.split(), row.split()))
    require(fields["TransactionalId"] == txid, "wrong transaction")
    return int(fields["CoordinatorId"])


def serve(port, gate, folder):
    """Block a real Kafka call at one boundary, only inside this drill process."""
    import confluent_kafka
    import uvicorn

    if gate:
        producer = confluent_kafka.Producer

        class GatedProducer(producer):
            def pause(self, phase):
                if phase != gate or (folder / "release").exists():
                    return
                (folder / "entered").touch()
                until((folder / "release").exists, "gate release", timeout=90, delay=0.005)

            def begin_transaction(self):
                result = super().begin_transaction()
                self.pause("begin")
                return result

            def flush(self, timeout):
                result = super().flush(timeout)
                if not result:
                    self.pause("flush")
                return result

            def commit_transaction(self, timeout):
                result = super().commit_transaction(timeout)
                self.pause("commit")
                return result

        confluent_kafka.Producer = GatedProducer
    uvicorn.run("adpulse.collector:app", host="127.0.0.1", port=port, access_log=False)


@contextmanager
def collector(folder, mode, txid, gate="", port=PORT):
    env = dict(os.environ, KAFKA_BOOTSTRAP_SERVERS=BOOTSTRAP, TOPIC_PREFIX="adpulse",
               COLLECTOR_TRANSACTIONAL_ID=txid, COLLECTOR_TRACE_PATH=str(folder / "commits.jsonl"),
               COLLECTOR_MODE="B" if mode.startswith("B") else mode,
               COLLECTOR_PRODUCERS=mode[1:] if mode.startswith("B") else "2",
               COLLECTOR_QUEUE="64", COLLECTOR_GROUP="16", COLLECTOR_LINGER_MS="5", COLLECTOR_WAIT_MS="100")
    cmd = [sys.executable, __file__, "--serve", str(port), gate, str(folder)]
    if env.get("ADPULSE_COLLECTOR_CPUSET"):
        cmd = ["taskset", "-c", env["ADPULSE_COLLECTOR_CPUSET"], *cmd]
    with (folder / f"collector-{port}.log").open("a") as log:
        child = subprocess.Popen(cmd, env=env, stdout=log, stderr=log)

        def ready():
            require(child.poll() is None, "collector stopped at startup")
            try:
                return requests.get(f"http://127.0.0.1:{port}/health", timeout=1).ok
            except requests.RequestException:
                return False

        try:
            until(ready, "collector startup", delay=0.2)
            yield child
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(30)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()


def snapshot():
    """After the collector stops, read through the high offsets, including control records."""
    conf = {"bootstrap.servers": BOOTSTRAP, "group.id": "ingest-proof-" + uuid.uuid4().hex,
            "enable.auto.commit": False, "enable.partition.eof": True, "isolation.level": "read_committed"}
    with closing(Consumer(conf)) as consumer:
        parts = [TopicPartition(t, p, 0) for t in INPUTS for p in range(3)]
        ends = {}
        for tp in parts:
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            require(low == 0, "input log already truncated")
            ends[tp.topic, tp.partition] = high
        consumer.assign(parts)
        records = {}
        deadline = time.monotonic() + 90
        while ends:
            require(time.monotonic() < deadline, "input did not reach high offsets")
            msg = consumer.poll(1)
            if msg is None:
                continue
            part = msg.topic(), msg.partition()
            if msg.error():
                require(msg.error().code() == KafkaError._PARTITION_EOF, str(msg.error()))
                if msg.offset() >= ends.get(part, 0):
                    ends.pop(part, None)
            else:
                records[(*part, msg.offset())] = json.loads(msg.value())
    return records


def verify_source(records, requests_by_id, acks, copies, previous=None):
    """Only manifests verified by a preceding successful drill may lack a current request."""
    if previous is None:
        previous = {}
    raw = {k: v for k, v in records.items() if k[0] == INPUTS[0]}
    manifests = [v for k, v in records.items() if k[0] == INPUTS[1]]
    by_id = {m["batch_id"]: m for m in manifests}
    require(len(by_id) == len(manifests), "duplicate manifest")
    hashes = {batch: digest(m) for batch, m in by_id.items()}
    require(previous.items() <= hashes.items(), "verified manifest changed or disappeared")
    require(len({a["batch_id"] for a in acks}) == len(acks), "duplicate ACK")
    for ack in acks:
        m = by_id[ack["batch_id"]]
        require(m["batch_id"] not in previous, "ACK for an earlier manifest")
        require(ack == dict(batch_id=m["batch_id"], client_batch_id=m["client_batch_id"], accepted=m["count"],
                            received_at=m["received_at"], manifest_sha256=hashes[m["batch_id"]],
                            receipt_ids=m["receipt_ids"]),
                "ACK does not match committed manifest")
    counts, expected = Counter(), set()
    for m in manifests:
        client_id, batch = m["client_batch_id"], m["batch_id"]
        ids = [f"{batch}:{i}" for i in range(m["count"])]
        require(ids == m["receipt_ids"] and len(ids) == len(m["records"])
                and set(ids) == {r["receipt_id"] for r in m["records"]}, "invalid receipt list")
        if batch not in previous:
            require(client_id in requests_by_id, f"unmatched manifest: {batch}")
            counts[client_id] += 1
            require(len(ids) == len(requests_by_id[client_id]["events"]), "wrong event count")
        for ref in m["records"]:
            key = ref["topic"], ref["partition"], ref["offset"]
            p = raw[key]
            require(digest(p) == ref["sha256"] and ref["receipt_id"] == p["receipt_id"] == ids[p["index"]]
                    and p["receipt_id"] not in expected and p["batch_id"] == batch
                    and p["client_batch_id"] == client_id and p["received_at"] == m["received_at"],
                    "raw record disagrees with receipt")
            if batch not in previous:
                require(p["event"] == requests_by_id[client_id]["events"][p["index"]], "wrong input payload")
            expected.add(p["receipt_id"])
    require(len(expected) == len(raw), "raw record without a manifest")
    require(counts == copies, f"unexpected visible attempts: {counts}")
    return expected, hashes


def verify_pipeline(root, folder, records, expected, manifests, report):
    db, objects = ClickHouse(), S3Objects()
    index_path = root / "archive.sqlite"
    hashes = {key: digest(value) for key, value in records.items()}

    def complete():
        with closing(ArchiveIndex(index_path)) as index:
            index.refresh(objects)
            archived = {(t, p, o): h for t, p, o, h in index.db.execute(
                "SELECT topic,part,off,hash FROM records WHERE kind IN ('raw','receipt')")}
            if archived != hashes:
                return False
        stored = db.query("SELECT batch_id,receipt_ids,payload FROM adpulse.receipts FINAL FORMAT JSONEachRow")
        if {r["batch_id"]: digest(json.loads(r["payload"])) for r in stored} != manifests:
            return False
        if {rid for r in stored for rid in r["receipt_ids"]} != expected:
            return False
        lineage = db.query("SELECT receipt_id,disposition FROM adpulse.quality FINAL "
                           "WHERE disposition!='signal' FORMAT JSONEachRow")
        if {r["receipt_id"] for r in lineage} != expected:
            return False
        events = {v["receipt_id"]: v["event"]["event_id"] for k, v in records.items() if k[0] == INPUTS[0]}
        cleaned = Counter(events[r["receipt_id"]] for r in lineage if r["disposition"] == "cleaned")
        report.update(archived_raw=len(events), stored_manifests=len(stored),
                      duplicate_clean_events=sum(n - 1 for n in cleaned.values()),
                      duplicate_classifications=sum(r["disposition"] == "duplicate" for r in lineage))
        require(len(lineage) == len(expected) and set(cleaned) == set(events.values())
                and not report["duplicate_clean_events"], "incorrect deduplication")
        with tempfile.TemporaryDirectory(dir=folder) as work:
            result = reconcile(index_path, Path(work) / "oracle.sqlite", db=db, objects=objects,
                               expected_receipts=expected)
        result.pop("elapsed_seconds", None)
        write_json(folder / "reconcile.json", result)
        report.update(differences=result.get("difference_count"),
                      missing=result["completeness"]["archive_missing_count"],
                      pending=result["completeness"]["processing_pending_count"])
        if not result["passed"]:
            return False
        # Count logical keys on the latest snapshot, excluding obsolete versions.
        rows = db.iter_query("SELECT record_type, payload FROM adpulse.results FINAL "
                             "WHERE release_id='live-v1' FORMAT JSONEachRow")
        business = Counter((r["record_type"], json.loads(r["payload"])[r["record_type"] + "_key"]) for r in rows)
        report.update(duplicate_business_keys=sum(n - 1 for n in business.values()),
                      metrics=result["expected_metrics"], associations=result["expected_associations"])
        require(not report["duplicate_business_keys"], "duplicate business results")
        return True

    until(complete, "archive / disk oracle / ClickHouse convergence", timeout=210, delay=3)


def exercise(folder, mode, case, nodes, admin, bodies, report, timed):
    txid = "opad-drill-" + folder.name
    acks = []
    attempts = report["attempts"]
    copies = Counter({k: 1 for k in bodies})
    inputs = list(bodies.values())

    def post(body, port=PORT, timeout=150):
        key = body["client_batch_id"]
        try:
            response = requests.post(f"http://127.0.0.1:{port}/v1/events", json=body, timeout=timeout)
            status = response.status_code
        except requests.Timeout:
            status = "timeout"
        except requests.ConnectionError:
            status = "connection_lost"
        attempts.append(dict(client_batch_id=key, port=port, status=status))
        if status == 202:
            ack = response.json()
            require(ack["client_batch_id"] == key and ack["accepted"] == 100, "invalid response")
            acks.append(ack)
        return status

    def retry(body):
        def check():
            status = post(body)
            require(status in {202, 503}, f"retry failed: {status}")
            return status == 202
        until(check, "retry admission", timeout=30, delay=0.2)

    def entered():
        until((folder / "entered").exists, "transaction phase", timeout=30, delay=0.01)

    gate = {1: "begin", 2: "flush", 3: "flush", 4: "", 5: "commit"}[case]
    with ThreadPoolExecutor(max_workers=8) as pool, collector(folder, mode, txid, gate) as child:
        leader = until(lambda: topology(admin), "full ISR")
        if case in (1, 2):
            target = leader if case == 1 else coordinator(nodes[1], txid + ("-0" if mode.startswith("B") else ""))
            report.update(raw_partition_0_leader=leader, killed_node=target)
            primary = pool.submit(post, inputs[0])
            entered()
            require(not primary.done(), "request ended before broker fault")
            node = nodes[target]
            docker("kill", "--signal", "KILL", node)
            try:
                if timed:
                    start = monotonic_ns()
                others = [pool.submit(post, body) for body in inputs[1:]]
                (folder / "release").touch()
                results = [future.result() for future in [primary, *others]]
                for body, status in zip(inputs, results, strict=True):
                    if status != 202:
                        require(status in (503, "timeout", "connection_lost"), f"unexpected HTTP {status}")
                        retry(body)
                if timed:
                    report["drain_ns"] = monotonic_ns() - start
                require(topology(admin) is None, "expected reduced ISR")
            finally:
                docker("start", node)
            until(lambda: topology(admin), "ISR after broker restart", timeout=180, delay=2)
        elif case == 3:
            primary = pool.submit(post, inputs[0])
            entered()
            child.kill()
            require(child.wait(15) == -9 and primary.result() == "connection_lost", "collector kill failed")
            with collector(folder, mode, txid):
                retry(inputs[0])
        elif case == 4:
            # Exercise concurrent admissions on the original before fencing it.
            wave = list(pool.map(post, inputs[:-1]))
            for body, status in zip(inputs[:-1], wave, strict=True):
                if status == 503:
                    retry(body)
                else:
                    require(status == 202, "pre-fence failure")
            with collector(folder, mode, txid, port=PORT + 1):
                require(post(inputs[-1], PORT + 1) == 202, "successor did not commit")
                width = int(mode[1:]) if mode.startswith("B") else 1
                for _ in range(width):
                    require(post(inputs[0]) == 503, "fenced writer still admitted a commit")
                health = requests.get(f"http://127.0.0.1:{PORT}/health", timeout=5)
                report["fenced_health"] = health.status_code
                if mode != "A0":
                    require(health.status_code == 503, "fenced collector still ready")
        else:
            primary = pool.submit(post, inputs[0], PORT, 3)
            entered()
            require(primary.result() == "timeout", "missing lost-ACK timeout")
            (folder / "release").touch()
            retry(inputs[0])
            copies[inputs[0]["client_batch_id"]] = 2
    write_json(folder / "acks.json", acks)
    report["ack_events"] = sum(a["accepted"] for a in acks)
    require(Counter(a["client_batch_id"] for a in acks) == Counter(bodies.keys()), "missing ACK after retry")
    trace = read_jsonl(folder / "commits.jsonl")
    report["group_sizes"] = [len(t["batch_ids"]) for t in trace]
    return acks, copies


def run(root, mode, case, timed, rows=None):
    folder = root / f"{mode}-{case}-{uuid.uuid4().hex[:10]}"
    folder.mkdir()
    report = dict(mode=mode, case=case, passed=False, attempts=[], run=folder.name,
                  kernel=os.uname().release, client_cpus=sorted(os.sched_getaffinity(0)),
                  collector_cpus=os.getenv("ADPULSE_COLLECTOR_CPUSET", os.environ["ADPULSE_CPUSET"]),
                  broker_cpus=os.getenv("ADPULSE_BROKER_CPUSET", os.environ["ADPULSE_CPUSET"]))
    try:
        nodes = lab_nodes(root)
        admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
        require_quorum(admin)
        objects = S3Objects()

        def ready():
            with closing(ArchiveIndex(root / "archive.sqlite")) as index:
                index.refresh(objects)
                return len(index.dimensions()) >= 4
        until(ready, "archived dimensions")
        count = {1: 4, 2: 4, 3: 1, 4: 5, 5: 1}[case]
        seed, start = int(folder.name[-10:], 16), now_ms() - 100000
        report.update(seed=seed, event_start_ms=start)
        bodies = {}
        for i in range(count):
            key = f"{folder.name}-{i}"
            bodies[key] = dict(client_batch_id=key, events=generate(100, seed+i, start, "normal")["transport"][:100])
        write_json(folder / "inputs.json", bodies)
        checkpoint = root / "verified-manifests.json"
        previous = json.loads(checkpoint.read_text()) if checkpoint.exists() else {}
        acks, copies = exercise(folder, mode, case, nodes, admin, bodies, report, timed)
        records = snapshot()
        expected, manifests = verify_source(records, bodies, acks, copies, previous)
        report["missing_ack_events"] = 0
        verify_pipeline(root, folder, records, expected, manifests, report)
        write_json(checkpoint, manifests)
        report["passed"] = True
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"[:300]
        raise
    finally:
        write_json(folder / "result.json", report)
        if rows is not None:
            rows.write(canonical(report) + "\n")
        print(canonical(report), flush=True)


def main():
    if sys.argv[1:2] == ["--serve"]:
        serve(int(sys.argv[2]), sys.argv[3], Path(sys.argv[4]))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=MODES)
    parser.add_argument("cases", type=int, nargs="+", choices=range(1, 6))
    parser.add_argument("--timed", action="store_true", help="Record broker drain in a reserved measurement window")
    args = parser.parse_args()
    if args.timed:
        require(os.getenv("OP_MEASURE_CPUS") and set(args.cases) <= {1, 2}, "timing needs a broker fault window")
    os.environ.update(CLICKHOUSE_URL="http://127.0.0.1:27523", S3_ENDPOINT="http://127.0.0.1:27500")
    root = Path(os.environ["ADPULSE_LAB_DIR"]).resolve(strict=True)
    for case in args.cases:
        run(root, args.mode, case, args.timed)


if __name__ == "__main__":
    main()
