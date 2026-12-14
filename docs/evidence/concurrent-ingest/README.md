# Concurrent ingestion after Kafka commit

**All 35 fault checks passed.** Across seven collector modes, clients
received 105 acknowledgements for 10,500 events. Kafka, the disk archive
and ClickHouse agreed on 112 manifests covering 11,200 raw records.
Retries after lost responses accounted for 700 repeated events. No
acknowledged event was missing and no duplicate business key survived.
See the [fault table and raw rows](faults.md).

| Question | Result |
| --- | --- |
| How long do four requests take to clear after losing a leader or coordinator? | [9.388–23.641 s](faults.md#fault-checks) including retries, one trial per mode and fault |
| How many events/s can each mode acknowledge within the latency and failure limits? | [B8 acknowledged 23,961.67 events/s and D 23,981.67](capacity.md#highest-qualifying-offered-rate) at the highest tested load |
| What do shared commits change at the same offered load? | [D versus B8 at 240 requests/s](capacity.md#shared-commits-against-b8) gained 25 ACK events/s and added 84.467 ms to p99 by paired medians |
| Which mode should a caller choose? | Pending |

## What changes across modes

The collector returns HTTP 202 only after Kafka commits both raw events
and a manifest per request. A0 serializes calls behind a lock. A rejects
a request if its one slot is busy. B2, B4 and B8 run separate transactional
producers. C and D share commits across up to 16 requests while preserving
individual receipts. C waits up to 5 ms to form a group. D takes the next
group when the writer becomes free and rejects work above its estimated
100 ms wait budget. See the [settings](../../../collector/README.md)
and [downstream ordering checks](concurrency.md).

## How to read the results

The [protocol and run commands](protocol.md#reproduction) specify an
open-loop load of 100 synthetic events per request at 20, 50, 100, 160
and 240 requests/s. Each rate needs five passing rounds with ACK p99
at most 1 s, fewer than 1% non-ACKs, send lag p99 at most 20 ms and
complete transaction matches. All timeouts and unsent slots count as
failures. ACK throughput uses **completion time**. Latency and transaction
analysis use requests **due** in the 120 s window. A late warmup ACK can
count toward throughput alone and a late measured ACK can contribute to
latency and trace analysis only. A transaction contributes its entire group when selected.

The timed layout reserves four performance cores (logical CPUs 0, 2, 4,
6) for a single collector, efficiency cores 16–21 for brokers and any
fault pipeline, and 22–23 for the client. The host runs Linux
7.0.0-48-generic on an i9-13900K. Kafka 3.9.0 uses three replicas and
minimum ISR 2. [Single-broker smoke checks](smoke.md) are separate.

## Limits

No acceptance thresholds were relaxed. The [fault checks](fault-protocol.md)
cover a finite wave and identical retries inside the deduplication window.
A timeout can hide a successful commit. Different payloads sharing an ID
and late retries remain untested. A0's health probe stayed ready after
fencing. The load test ends at the collector's HTTP response. It gives
no sustained Flink or ClickHouse capacity estimate. The three brokers
share a host, so these trials cannot establish cross-host availability.
