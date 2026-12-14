# Concurrent ingestion after Kafka commit

**Use B8 for low acknowledgement latency with 100-event requests.**
Set `COLLECTOR_MODE=B` and `COLLECTOR_PRODUCERS=8` on one collector.
It acknowledged a median **23,961.67 events/s** at 240 requests/s.
Natural batching (D) also passed all five rounds at this highest tested
rate. B8 wins the [predefined tie-break](protocol.md#decision-rules)
on worst-round p99, **28.271 ms** against **113.261 ms**. The default
remains A0. The grid gives a lower bound for B8 and D.

## Highest load sustained in all five rounds

Each HTTP 202 follows a Kafka commit covering the raw events and a separate
receipt manifest per request. Throughput is the median across five rounds.
Latency and failure columns show the worst round for each metric.

| Mode | Requests/s | ACK events/s | ACK p99 (ms) | Failed requests |
| --- | ---: | ---: | ---: | ---: |
| A0 · blocking lock | None | — | — | — |
| A · one slot, reject when busy | 20 | 1,989.17 | 53.037 | 0.8333% |
| B2 · two producers | 50 | 4,995.00 | 41.207 | 0.1333% |
| B4 · four producers | 160 | 15,885.83 | 33.509 | 0.9062% |
| B8 · eight producers | 240 | 23,961.67 | 28.271 | 0.2326% |
| C · timed batching | 160 | 16,000.00 | 107.351 | 0.0000% |
| D · natural batching | 240 | 23,981.67 | 113.261 | 0.1042% |

**When to share commits.** Choose `COLLECTOR_MODE=D` if fewer failed
requests and lower collector CPU matter more than latency. D takes the
next group when the writer becomes free and applies a 100 ms estimated
wait budget. At 240 requests/s it averaged 7.53 requests per transaction
by the median of round means. In [paired comparisons with B8](capacity.md#shared-commits-against-b8)
it gained 25 ACK events/s and saved 4.52 CPU ms per 1,000 ACKed events,
at a cost of 84.467 ms in p99. Each figure is the median of five
within-round differences. B8 commits requests independently. With D or
C, up to 16 requests can fail together. See [mode settings](../../../collector/README.md).

**Where the limits showed up.** A0 passed only three rounds at 20
requests/s. Raw writes through flush accounted for 88.35% of observed
transaction time and commit for 11.12% by median round share. At higher
loads A0 had no measured ACKs. C waits up to 5 ms to group requests.
At 240 requests/s the client missed 93,819 send slots for C, so that
point cannot establish the collector's limit. The [full table](capacity.md)
retains all 175 rounds, including 67 that missed a requirement.

## What a retry means

[All 35 fault checks](faults.md) passed. Four requests cleared in
9.388–23.641 s including retries after losing a leader or coordinator,
one trial per mode and fault. The other cases covered collector restart,
producer fencing and lost responses. A timeout can hide a commit.
Retrying identical events after losing the response produced two manifests
but one cleaned copy per event. Across 10,500 acknowledged events and
11,200 archived records, [replay](concurrency.md) found zero missing
acknowledged events, business differences or duplicate business keys.
The checks cover identical retries inside the deduplication window.
Conflicting payloads and late retries remain untested. A0 still reported
ready after fencing.

## Scope and reproduction

The [open-loop runs](protocol.md#reproduction) used 100 synthetic events
per request, 30 s warmup and 120 s measurement. Each round required
positive throughput, ACK p99 ≤ 1 s, less than 1% failures including
timeouts and unsent slots, send lag p99 ≤ 20 ms and complete ACK matches.
No thresholds changed. Throughput counts ACKs received in the window.
Latency and trace analysis use requests due in it, so responses crossing
a boundary can enter only one sample. Traces include whole transactions.

One i9-13900K host ran Linux 7.0.0-48-generic. The collector used four
performance cores (0, 2, 4, 6). Three Kafka 3.9.0 brokers and any fault
pipeline used efficiency cores 16–21, the client 22–23. Replication
factor was 3 with minimum ISR 2. [Single-broker checks](smoke.md) were
separate. Capacity ends at HTTP acknowledgement. Downstream reconciliation
ran on the fault inputs only. Sustained Flink and ClickHouse throughput,
full overload replay and cross-host availability remain unmeasured.
