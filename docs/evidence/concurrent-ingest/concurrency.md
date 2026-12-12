# Concurrent ingestion and downstream correctness

Seven functional drills passed on 2026-12-12 under the
[precommitted protocol](fault-protocol.md) at `b6876c0`. The client
received 25 successful responses for 2,500 events. Kafka, the archive
and ClickHouse agreed on 26 manifests covering 2,600 records. One
committed request lost its response. Flink classified the 100 repeated
events as duplicates, leaving exactly one cleaned record per event ID.
The final disk replay matched all 240 metric keys and 452 associations.

[Per-run records](fault-smoke.jsonl) include every HTTP attempt, seeds,
transaction sizes and reconciliation counts. HTTP counts and group sizes
below are per case. The archive column is cumulative on a single stack.
Every row had zero missing acknowledged events, unclassified receipts,
duplicate cleaned events, duplicate business keys and business differences.

| Mode | Fault | 202 | 503 | Other | Requests per commit | Archived raw |
| --- | --- | ---: | ---: | --- | --- | ---: |
| B2 | Coordinator 2 killed | 4 | 2 | — | 1, 1, 1, 1 | 400 |
| B2 | Same-ID replacement | 5 | 4 | — | 1, 1, 1, 1, 1 | 900 |
| C | Collector killed after raw flush | 1 | 0 | 1 disconnect | 1 | 1,000 |
| C | Same-ID replacement | 5 | 1 | — | 4, 1 | 1,500 |
| D | Raw leader 3 killed | 4 | 3 | — | 1, 1, 1, 1 | 1,900 |
| D | Same-ID replacement | 5 | 1 | — | 1, 3, 1 | 2,400 |
| D | Timeout after commit | 1 | 1 | 1 timeout | 1, 1 | 2,600 |

In both grouped replacement checks the first four requests went to the
original collector. The last successful request went to its successor.
The new producer fenced the old one. A further write per old producer
returned 503, and all three original applications reported unhealthy.
C and D retained individual manifest hashes and source offsets even when
four and three requests respectively shared a commit.

## Ordering and limits

- [Flink](../../../flink-jobs/src/main/java/io/adpulse/CleanJob.java) reads
  committed input, keys first by scoped event ID and then by business
  identity. Identical retries within the ten-minute processing-time window
  have the same business payload whichever arrives first.
- The [sink](../../../adpulse/storage.py) checks delivery hashes and
  routes, and selects the latest offset for a result key in its own
  partition. The [archive index](../../../adpulse/archive_index.py) binds
  each receipt to a topic, partition, offset and hash. Disk replay orders
  the packets by received time, batch ID and index. None of these checks
  needs sequential HTTP completion or exactly one manifest per transaction.
- Conflicting payloads for the same business ID could have different
  first arrivals in Flink and disk order. Identical retries outside the
  streaming window also have different deduplication guarantees. Neither
  case is covered by this workload. Downstream semantics are unchanged.

## Scope and reproduction

Run the subset in the [protocol](fault-protocol.md). Each line in the
JSONL is the corresponding case's `result.json`. The stack ran on Linux
7.0.0-48-generic, CPUs 24–31 (efficiency cores), 128 CPU shares per
container, with Python 3.12.15, confluent-kafka 2.10.0, Kafka 3.9.0 and
Flink 1.20.5. The host client, collectors, brokers and downstream services
shared these CPUs. The checks used a real replicated cluster on one host.
They cover a subset of mode and fault pairs and measure no performance
or recovery times.
