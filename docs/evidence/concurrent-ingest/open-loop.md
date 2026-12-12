# Open-loop collector load

[ingest_load.py](../../../scripts/ingest_load.py) targets the collector alone.
The existing pipeline soak test still runs independently. Each arrival carries
100 events from the normal generator. Before starting the clock, the client
serializes 64 templates (the first 100 transport records for each generator
seed from 10000 through 10063). It cycles through them, replacing the seed in
linked IDs with the run seed and arrival index. Use different run seeds when
sharing a data set. Rebuild any request with `payload(templates(event_start_ms),
seed, index)` using the saved configuration and request log.

## Functional check

On 2026-12-12 the blocking writer acknowledged six requests (600 events).
All six distinct batch IDs matched committed transaction trace entries. A
`read_committed` consumer verified the six manifest hashes from the client
against the receipt topic. This smoke check supplies no capacity estimate.

The check used a fresh single Kafka 3.9.0 broker, three partitions per topic,
one replica, and one host Uvicorn process. The broker ran on CPUs 24–31
(efficiency cores) with 128 CPU shares. The client and collector used the
same CPU list. To repeat with the broker from the [isolated stack](smoke.md),
start only Kafka, create `adpulse.raw` and `adpulse.receipts` with those topic
settings, then run the following from the repository root with a fresh
artifact directory.

```bash
mkdir artifacts/ingest-smoke
export KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:27592
export COLLECTOR_TRACE_PATH=artifacts/ingest-smoke/commits.jsonl
.venv/bin/python -m uvicorn adpulse.collector:app --host 127.0.0.1 --port 27588
```

In a second shell, once the collector is ready, run

```bash
.venv/bin/python scripts/ingest_load.py --url http://127.0.0.1:27588 \
  --rate 3 --warmup 1 --seconds 1 --seed 712 \
  --trace artifacts/ingest-smoke/commits.jsonl --output artifacts/ingest-smoke/client
```

The output directory must be new. For the manifest check, read all three
receipt partitions from offset zero with `isolation.level=read_committed`.
For each batch ID in `requests.jsonl`, check the manifest count is 100 and
compare `adpulse.common.digest(manifest)` with `manifest_sha256`.

## Counting requests and transactions

- `config.json` records the rate in **requests per second**, durations in
  seconds (defaults 30 warmup and 120 measured), and clock origin. All
  `*_ns` timestamps use monotonic nanoseconds except the UTC anchor.
- `requests.jsonl` contains one row per scheduled slot in completion order.
  Slot i is due at start + floor(i × 10⁹ / rate) ns. `attempt_ns` precedes
  HTTP dispatch. `sent_ns` marks the HTTP/1.1 header write start, after
  connection setup. It stays null if sending never started. `end_ns` marks
  full response receipt before JSON validation, or failure detection.
  The timeout covers the entire attempt. No retries run automatically.
  Reaching the client concurrency limit records a failed slot immediately.
- `summary.json` counts events from valid 202 responses **received** in
  [warmup end, measurement end), including warmup carryover and excluding
  drain. Rates divide by the fixed measurement duration. Latency, send lag
  and failure fractions use requests **scheduled** in that window, including
  their late outcomes. ACK latency is end minus sent. Percentiles use
  nearest rank. An ACK requires a nonempty batch ID, matching client ID,
  count and ordered receipt IDs, and a 64-digit hexadecimal manifest
  hash. The [fault checks](fault-protocol.md) verify hash contents
  against Kafka. HTTP 503 is a rejection. All non-ACK outcomes, including
  malformed responses, timeouts and unsent slots, contribute to the failure
  fraction. Warmup outcomes are separate.
- Set `COLLECTOR_TRACE_PATH` to a fresh writable JSONL path for each run and
  pass the same file to `--trace`. Each committed transaction records begin,
  raw serialization/produce through flush, manifest assembly/produce and
  blocking commit call durations. Their sum excludes lock wait, packet
  preparation, trace I/O and response encoding. Trace writes happen after
  unlocking and can add to client latency. Use identical tracing across runs.
- The transaction summary joins by server batch ID and counts each transaction
  containing a measured ACK once, including all its requests and events.
  Stage shares divide summed stage time by summed transaction time.
  Check for a missing trace file, missing ACK matches or repeated IDs before
  interpreting the decomposition. Failed attempts stay in the client log.
