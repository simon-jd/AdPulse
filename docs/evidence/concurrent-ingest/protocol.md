# Replicated collector capacity protocol

How many committed events per second can each collector acknowledge with
p99 at most one second and fewer than 1% rejected requests? What changes
when requests share a transaction? The following choices precede the
capacity runs. The [functional checks](concurrency.md) supply no rates.

## Workload and order

One arrival is one HTTP request containing 100 normal events. Use the
[open-loop client](open-loop.md) without retries, with at most 512
in-flight attempts and a five-second total timeout. The five rates span
a light arrival every 50 ms through a new request roughly every 4 ms.
Each of the seven modes gets the entire schedule below.

| Requests/s | Offered events/s | Warmup slots (30 s) | Measured slots (120 s) | Repetitions |
| ---: | ---: | ---: | ---: | ---: |
| 20 | 2,000 | 600 | 2,400 | 5 |
| 50 | 5,000 | 1,500 | 6,000 | 5 |
| 100 | 10,000 | 3,000 | 12,000 | 5 |
| 160 | 16,000 | 4,800 | 19,200 | 5 |
| 240 | 24,000 | 7,200 | 28,800 | 5 |

Run rates in ascending order. Each rate and repetition is one reserved
unit with seven separate 150-second runs. Odd repetitions use A0, A,
B2, B4, B8, C, D. Even repetitions reverse that order. Each run gets
fresh brokers, topics, client and collector. Within a unit the payload
seed is fixed at 2026121200000 + 10 × rate + repetition. IDs can be
reused across these isolated stacks. Timestamps reflect each run's start.
Keep the same tracing, worker count and Kafka settings throughout.

First inspect the A0 breakdown of raw writes through flush, manifest
writes and blocking commit, starting with the first run. Report these
shares by load using the transaction definitions in the client notes.
Compare B, C and D with A0 at matched rate and repetition. Retain C
and D even if the process saturates. The stage breakdown alone cannot
establish the throughput benefit of batching.

## Decision rules

1. Run [all five fault cases](fault-protocol.md) for each mode before
   capacity testing. Require all 35 checks to pass, including the
   three-way comparison. Cases 1 and 2 measure time to clear the four
   requests in the surviving quorum. Cases 3–5 check correctness only.
   Keep every failure and timed-out attempt, including failed drills
   that require a new stack. The checks cover a finite concurrent wave
   and identical retries within the deduplication interval.
2. Count valid ACKs received in the fixed measurement window, multiplied
   by 100 and divided by 120 seconds. For latency and failures use all
   120 × rate slots due in that window and wait for their outcomes.
   Include ACKs received after the window in latency only for this
   cohort. Use nearest-rank p50 and p99 from HTTP header send start
   to full ACK receipt. Report HTTP 503 separately. Count **every**
   non-ACK against the 1% budget, including other HTTP errors, malformed
   ACKs, timeouts, transport errors and unsent slots. Keep the original
   denominator. Store warmup outcomes separately.
3. A round qualifies only if there is acknowledged throughput, ACK
   p99 ≤ 1,000,000,000 ns and the failed fraction is strictly below
   0.01. Also require send lag p99 ≤ 20 ms for sent requests and a
   transaction trace matching every measured ACK exactly once. Retain
   and flag any round failing these conditions. Missing latency cannot
   qualify. Do not substitute a successful repeat for a failed round.
4. A mode sustains a tested rate only if **all five rounds** qualify.
   Report each cell's median round throughput, median of round p50s,
   worst round p99, worst rejection and failure fractions, median of
   round mean transaction sizes and median CPU cost. Preserve individual
   rounds and give the sample count for any incomplete metric.
   Select the highest qualifying offered rate per mode and quote its
   median measured ACK events/s. If none qualifies, report no qualifying
   rate. If the highest rate qualifies, the grid supplies a lower bound.
   Do not interpolate between rates. At a common load, compare the
   paired per-round differences in throughput and p99 using their median.
   Show the failure rates alongside any latency difference.
5. For a general recommendation prefer the highest sustainable offered
   rate. Break ties at that load by lower worst round p99, then by
   lower median collector CPU per thousand acknowledged events when
   available. Report ties and workload-specific trade-offs. A client
   timeout is an unknown commit outcome and never a successful ACK.

The [matrix driver](../../../scripts/ingest_matrix.py) implements the
order, per-round checks and five-round cell rule. Keep incomplete units,
HTTP errors and execution failures with their logs. Resolve execution
failures before continuing and label any replacement attempts. A host
interruption or overlap invalidates timing for the entire affected unit.
Rerun it in a new directory. Never pool an interrupted run with valid runs.

## Environment and accounting

Use a single Linux host with three Kafka 3.9.0 broker/controller
processes, full ISR at the start, three partitions per input topic,
replication factor 3 and minimum ISR 2, including RF 3 and minimum ISR 2
for the transaction log. Use the [quorum overlay](../../../deployment/compose.ingest-quorum.yaml).
One host Uvicorn process uses the [mode defaults](../../../collector/README.md),
all-replica acknowledgements and the same transaction timeout. Only
faults start the downstream stack. Capacity measures the HTTP commit
boundary. Fault checks establish downstream correctness on their own
inputs. Single-broker smoke results stay separate.

Reserve logical CPUs 0–7 and 16–23 on the i9-13900K for each timed
unit. Use one hardware thread from each of four performance cores
(0, 2, 4, 6) for the collector. Leave the sibling threads 1, 3, 5, 7
unused by the test. Pin the brokers and any fault pipeline containers
to efficiency cores 16–21 and the client to efficiency cores 22–23.
Each container gets 128 CPU shares. Record the kernel, revision,
Python version and CPU assignments in each unit's environment file.
Use the assigned development CPUs for untimed functional work.

Sample Linux process user plus system CPU ticks across all collector
threads at warmup end and measurement end. Convert the difference to
milliseconds with the recorded ticks per second, then multiply by
1,000 and divide by ACK events received in that window. This includes
work spent on rejections and attempts that eventually time out. Keep
both monotonic observation times. Mark the cost unavailable on a read
error, zero completions or boundary error above 100 ms. The score
uses the observed HTTP outcomes independently of CPU availability.

## Reproduction

Use the build and cached images in the [smoke instructions](smoke.md).
Start from the repository root with the named Compose project idle.
Set `OUT` to an absolute directory on a disk with at least 215 GiB
free. The driver refuses existing attempt directories. The following
commands illustrate the order. Use a separate exclusive reservation
for each timed unit and the CPU topology described above.

```bash
set -eu
: "${OUT:?}"
matrix=".venv/bin/python -m scripts.ingest_matrix"
$matrix plan
$matrix smoke "$OUT/smoke"
for mode in A0 A B2 B4 B8 C D; do
    $matrix "fault-$mode" "$OUT/fault-$mode"
done
```

Run the following once for each remaining key from the plan, starting
with `drain-A0` through `drain-D`, then `rate-20-1` through `rate-240-5`.

```bash
taskset -c 0-7,16-23 .venv/bin/python -m scripts.ingest_matrix "${key:?}" "$OUT/$key"
```

Save the exit status and reservation record for each attempt. Checkpoint
only a complete, validated unit with a clean reservation and zero exit
status. Resume from the first unit without such a checkpoint. A complete
capacity unit can contain nonqualifying rounds. Each `rows.jsonl` records
the unit's summary rows in execution order. Fault reports also live under
`lab/<run>/result.json`, including failures. Each capacity mode keeps
its own collector log, transaction trace and client artifacts. The driver
reclaims only the three temporary broker data directories after a
successful shutdown of the matching capacity or smoke stack.

### Rebuild the tables

Keep attempt directories outside the checkout or under `ingest-runs/`.
The example assumes one complete, valid reservation per timed key and
the directory names above. Select only those units, keeping every
nonqualifying round in them. List execution failures, interruptions
and replacements separately with their original outcomes. Do not mix
invalid timing samples into the tables.

```bash
.venv/bin/python -m scripts.ingest_tables faults "$OUT"/{fault,drain}-*/rows.jsonl
.venv/bin/python -m scripts.ingest_tables capacity "$OUT"/rate-*/rows.jsonl
```

The renderer also accepts concatenated JSONL files. Preserve row order
within each unit. It reuses the matrix checks and refuses incomplete or
duplicate units. Percentages and times are rounded for display only.
