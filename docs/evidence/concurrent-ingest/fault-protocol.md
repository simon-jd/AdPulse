# Collector fault checks

Use a disposable, single-host cluster. Keep Kafka's three combined
broker/controller processes, the two live Flink jobs, the disk reference
and ClickHouse separate from capacity runs. Use three partitions, RF 3,
minimum ISR 2, all acknowledgements, committed reads and the existing
checkpoint and deduplication settings. The [lab overlay](../../../deployment/compose.ingest-quorum.yaml)
changes no default single-broker settings. Run the [driver](../../../scripts/ingest_faults.py)
only against the fresh lab created below. Each invocation starts its own
host collector process and uses distinct IDs. A0 uses the blocking lock,
A has one slot, B2/B4/B8 use the indicated pool size, C and D each have
64 waiting places and groups of at most 16. C waits up to 5 ms from the
oldest enqueue. D has a 100 ms estimated wait budget.

## Work and pass criteria, fixed before the drills

Use the first 100 normal transport events for each generator seed, with
the seed incremented for each logical request. The process-local hook
in the drill pauses one real producer at the specified boundary. It never
substitutes simulated broker results. Include all attempts in the log.
Restore all three replicas before the next case.

1. Hold the first request after begin, before sending its records. Kill
   the leader for raw partition 0 with SIGKILL. Submit three more requests
   and release the first. Finish the four even with one broker down.
2. Hold after raw flush, before manifests. Find the coordinator for the
   first producer (pool index 0) with Kafka's transaction tool and kill
   that node. Use the same four-request workload as in case 1.
3. After raw flush, SIGKILL the collector. Require a disconnected client,
   restart with the same transactional IDs, retry the identical request
   and require exactly one committed copy.
4. Send four concurrent requests to the original. Retry busy requests.
   Start a second collector with the same IDs. It must commit a new
   request. The original must then fail a write per producer with 503.
   A, B, C and D must stop reporting ready. A0 retains its old probe.
5. Hold the first response after a successful commit until the HTTP
   client's three-second read timeout. Release and retry with the same
   client batch ID and events. Require two distinct manifests, one
   received ACK and one cleaned copy of each event across both attempts.

For broker failures wait for the first four outcomes, then retry any
unconfirmed request in input order with its original payload. Require
one ACK per logical request and a single committed copy in cases 1–4.
Report any additional visible copy as a failure of this stricter check,
even if downstream deduplication succeeds. Keep timeouts and rejected
attempts. The optional timed version of cases 1 and 2 measures a fixed
backlog on the surviving quorum from return of the kill command through
the final HTTP success, including retries, before broker restart. Run
that version only with reserved CPUs. Failed drains stay failed.

Read all six committed partitions from offset zero through their high
offsets after stopping the collectors. Start with no verified batches.
After each successful downstream check, save each batch ID and its
manifest hash in the lab's `verified-manifests.json`. All previous
entries must remain present and unchanged. Every new manifest
must match a request from this case. Match ACKs to complete manifest
hashes and verify receipt ownership, original payloads, offsets and
hashes in both directions. Require exact input and manifest equality
with the indexed archive and manifest equality with ClickHouse. Require
one non-signal disposition per receipt and one cleaned record per
distinct normal event ID. Replay the entire accumulated archive in
disk order and compare with the live latest business results, allowing
up to 210 seconds for downstream convergence, including completion of
the last check. A pass requires zero missing acknowledged events,
pending receipts, differences, duplicate cleaned events and duplicate
logical metric or association keys.
Physical retries and superseded snapshots do not count as duplicate
business results. A failed prerequisite or timeout fails the case.
Retain its report even if a later run succeeds. The workload exercises
identical retries within the streaming deduplication interval.

## Run a functional subset

Use the checkout, build and cached images from the [smoke test](smoke.md).
Set the allowed CPU list and an unused absolute path. All persistent
services use bind mounts. The script uses an otherwise idle project
named opad, with ports on loopback in 27500–27599. Run from the
repository root.

```bash
set -eu
export ADPULSE_CPUSET ADPULSE_LAB_DIR
bash scripts/ingest_lab.sh up
trap 'bash scripts/ingest_lab.sh down' EXIT
.venv/bin/python scripts/ingest_faults.py B2 2 4
.venv/bin/python scripts/ingest_faults.py C 3 4
.venv/bin/python scripts/ingest_faults.py D 1 4 5
```

The subset verifies the harness and supplies no performance or
recovery numbers. For a full correctness run use cases 1 through 5
for each mode, retaining each case's result, inputs, ACKs, collector
logs and disk report in its unique run directory. Use new data
directories across independent stacks.
