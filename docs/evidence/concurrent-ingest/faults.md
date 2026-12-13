# Collector fault results

**All 35 checks passed on 12–13 December 2026 UTC.** Across 14 fresh
three-broker stacks, 105 HTTP 202 responses confirmed 10,500 events.
Kafka, the indexed archive and ClickHouse agreed on 112 manifests for
11,200 raw records. Flink classified all 700 repeated events as duplicates.
Every check found zero missing acknowledged events, missing archive
records, pending receipts, duplicate cleaned events, duplicate business
keys and differences from disk replay.

The table retains 41 HTTP 503 responses, seven disconnects and seven
timeouts. A pass requires the specified outcome of the fault and
[reconciliation after retries](fault-protocol.md). A client can still
see a failed attempt even when a request commits.

## Cases 1–2

The four requests cleared in **10.837–23.641 s** after killing the
leader of raw partition 0 (case 1) and **9.388–22.797 s** after killing
the transaction coordinator (case 2). The first request was already
in progress. The other three arrived after the kill. The timer includes
retries and stops before broker restart and downstream reconciliation.

In each case A and D returned three 503s apiece and B2 returned two.
All 56 logical requests eventually received one ACK each, covering
5,600 events. C committed one request followed by a group of three
in both cases. D committed each request separately. Each combination
ran once, so these observations give no reliable ranking of recovery
times under sustained load.

## Cases 3–5

These checks accounted for 49 ACKs covering 4,900 events and 56
manifests covering 5,600 raw records.

- **Case 3.** After a kill between raw flush and commit, retrying the
  interrupted request produced exactly one committed copy in each mode.
- **Case 4.** The replacement committed successfully. All attempted
  writes to fenced producers returned 503. A0's old health endpoint
  continued to return 200. C and D retained separate manifests for
  every request even when several shared a commit.
- **Case 5.** A timeout after commit left two committed copies after
  retry, with distinct manifests. Each client saw only one ACK.
  Those retries produced no duplicate business results.
  Each mode retained one cleaned copy of each of the 100 repeated events.

In case 4, all modes except A0 reported HTTP 503 on the original
collector's health probe. Before replacement, C committed the four
requests together and D committed groups of three and one. The other
modes used four independent transactions. Each replacement committed
one more request.

## Fault checks

Cases 1 and 2 show seconds from broker kill return to the last of four ACKs,
including retries on the surviving quorum. Cases 3–5 have no timer.
HTTP counts include all attempts. Each row passed reconciliation.

| Mode | Case | Broker | Drain s | 202 | 503 | Timeout | Disconnect | Missing ACK events | Differences | Duplicate keys |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A0 | 1 | 2 | 10.837085 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| A0 | 2 | 3 | 9.388094 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| A0 | 3 | — | — | 1 | 0 | 0 | 1 | 0 | 0 | 0 |
| A0 | 4 | — | — | 5 | 1 | 0 | 0 | 0 | 0 | 0 |
| A0 | 5 | — | — | 1 | 0 | 1 | 0 | 0 | 0 | 0 |
| A | 1 | 2 | 15.735235 | 4 | 3 | 0 | 0 | 0 | 0 | 0 |
| A | 2 | 3 | 17.905324 | 4 | 3 | 0 | 0 | 0 | 0 | 0 |
| A | 3 | — | — | 1 | 0 | 0 | 1 | 0 | 0 | 0 |
| A | 4 | — | — | 5 | 4 | 0 | 0 | 0 | 0 | 0 |
| A | 5 | — | — | 1 | 1 | 1 | 0 | 0 | 0 | 0 |
| B2 | 1 | 3 | 12.633878 | 4 | 2 | 0 | 0 | 0 | 0 | 0 |
| B2 | 2 | 1 | 14.752239 | 4 | 2 | 0 | 0 | 0 | 0 | 0 |
| B2 | 3 | — | — | 1 | 0 | 0 | 1 | 0 | 0 | 0 |
| B2 | 4 | — | — | 5 | 4 | 0 | 0 | 0 | 0 | 0 |
| B2 | 5 | — | — | 1 | 0 | 1 | 0 | 0 | 0 | 0 |
| B4 | 1 | 1 | 19.035502 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| B4 | 2 | 3 | 13.992146 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| B4 | 3 | — | — | 1 | 0 | 0 | 1 | 0 | 0 | 0 |
| B4 | 4 | — | — | 5 | 4 | 0 | 0 | 0 | 0 | 0 |
| B4 | 5 | — | — | 1 | 0 | 1 | 0 | 0 | 0 | 0 |
| B8 | 1 | 3 | 23.641173 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| B8 | 2 | 2 | 22.323381 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| B8 | 3 | — | — | 1 | 0 | 0 | 1 | 0 | 0 | 0 |
| B8 | 4 | — | — | 5 | 8 | 0 | 0 | 0 | 0 | 0 |
| B8 | 5 | — | — | 1 | 0 | 1 | 0 | 0 | 0 | 0 |
| C | 1 | 1 | 13.175611 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| C | 2 | 3 | 19.871688 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| C | 3 | — | — | 1 | 0 | 0 | 1 | 0 | 0 | 0 |
| C | 4 | — | — | 5 | 1 | 0 | 0 | 0 | 0 | 0 |
| C | 5 | — | — | 1 | 0 | 1 | 0 | 0 | 0 | 0 |
| D | 1 | 3 | 14.685682 | 4 | 3 | 0 | 0 | 0 | 0 | 0 |
| D | 2 | 2 | 22.796897 | 4 | 3 | 0 | 0 | 0 | 0 | 0 |
| D | 3 | — | — | 1 | 0 | 0 | 1 | 0 | 0 | 0 |
| D | 4 | — | — | 5 | 1 | 0 | 0 | 0 | 0 | 0 |
| D | 5 | — | — | 1 | 1 | 1 | 0 | 0 | 0 | 0 |

## Evidence and reproduction

The [timed rows](fault-drain.jsonl) contain cases 1–2 and the
[functional rows](fault-functional.jsonl) contain cases 3–5.
Each file concatenates the seven units in mode order. HTTP attempts,
ACKs and group sizes are per case. Archive, classification and replay
counts accumulate within a stack. Sum only the case 2 and case 5
snapshots for final totals across the two sets of seven stacks.

Both sets used Linux 7.0.0-48-generic, Python 3.12.15, Kafka 3.9.0,
replication factor 3, minimum ISR 2 and 128 CPU shares per container.

| Cases | Revision | Collector CPUs | Brokers and pipeline | Client |
| --- | --- | --- | --- | --- |
| 1–2 | `8c37a0f` | 0, 2, 4, 6 (performance) | 16–21 (efficiency) | 22–23 (efficiency) |
| 3–5 | `a0b7de8` | 24–31 (efficiency) | 24–31 (shared) | 24–31 (shared) |

Three earlier reservations for A0 returned exit 75 before any work
started. All seven timed units exited successfully with no overlap or
interruption. The [matrix protocol](protocol.md#reproduction) describes
how to run the drills. To regenerate the table from the repository root, run

```bash
evidence=docs/evidence/concurrent-ingest
.venv/bin/python -m scripts.ingest_tables faults \
    "$evidence/fault-drain.jsonl" "$evidence/fault-functional.jsonl"
```
