# Replicated collector capacity

**B8 and D sustained the highest tested load of 240 requests/s.** Each
request carried 100 events. With independent producers, B8 acknowledged
23,961.67 events/s at a worst-round p99 of 28.271 ms. With shared commits,
D acknowledged 23,981.67 events/s at 113.261 ms. Higher loads remain
untested. These figures describe HTTP acknowledgements after Kafka commit.
The [fault checks](faults.md) cover downstream reconciliation separately.

The [decision rules](protocol.md#decision-rules) require all five rounds
to pass at a given load. Each needs ACK p99 at most 1 s, fewer than 1%
non-ACKs, send lag p99 at most 20 ms, positive throughput and complete
transaction matches. The tables include all 175 rounds, including 67 that
missed at least one condition. No thresholds changed.

## Highest qualifying offered rate

All five rounds must qualify. The top grid point gives a lower bound.

| Mode | Req/s | ACK events/s | Worst p99 ms | Worst failure | CPU ms/1k |
| --- | ---: | ---: | ---: | ---: | ---: |
| A0 | None | — | — | — | — |
| A | 20 | 1989.17 | 53.037 | 0.8333% | 60.24 |
| B2 | 50 | 4995.00 | 41.207 | 0.1333% | 64.75 |
| B4 | 160 | 15885.83 | 33.509 | 0.9062% | 38.28 |
| B8 | 240 | 23961.67 | 28.271 | 0.2326% | 25.43 |
| C | 160 | 16000.00 | 107.351 | 0.0000% | 32.91 |
| D | 240 | 23981.67 | 113.261 | 0.1042% | 24.24 |

## All loads

Medians across five rounds except for the passing count and worst p99, 503 and failure rates.
Transaction sizes use round means from complete traces. CPU is collector time per 1,000
acknowledged events. Parentheses give the available round count for incomplete metrics.
All scheduled failures, including timeouts and unsent requests, count against the budget.

| Mode | Req/s | Pass/5 | ACK events/s | p50 ms | p99 ms | 503 | Failure | Req/txn | Events/txn | CPU ms/1k |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A0 | 20 | 3 | 2000.00 | 29.037 | 4991.405 | 0.0000% | 58.5833% | 1.00 | 100.00 | 27.92 |
| A0 | 50 | 0 | 0.00 | — (n=0) | — (n=0) | 0.0000% | 100.0000% | — (n=0) | — (n=0) | — (n=0) |
| A0 | 100 | 0 | 0.00 | — (n=0) | — (n=0) | 0.0000% | 100.0000% | — (n=0) | — (n=0) | — (n=0) |
| A0 | 160 | 0 | 0.00 | — (n=0) | — (n=0) | 0.0000% | 100.0000% | — (n=0) | — (n=0) | — (n=0) |
| A0 | 240 | 0 | 0.00 | — (n=0) | — (n=0) | 0.0000% | 100.0000% | — (n=0) | — (n=0) | — (n=0) |
| A | 20 | 5 | 1989.17 | 36.043 | 53.037 | 0.8333% | 0.8333% | 1.00 | 100.00 | 60.24 |
| A | 50 | 0 | 2101.67 | 44.178 | 55.488 | 58.4833% | 58.4833% | 1.00 | 100.00 | 100.36 |
| A | 100 | 0 | 2509.17 | 40.116 | 54.338 | 74.9333% | 74.9333% | 1.00 | 100.00 | 103.56 |
| A | 160 | 0 | 2834.17 | 34.513 | 49.501 | 82.3177% | 82.3177% | 1.00 | 100.00 | 86.68 |
| A | 240 | 0 | 3092.50 | 31.636 | 51.781 | 87.1667% | 87.1667% | 1.00 | 100.00 | 83.45 |
| B2 | 20 | 5 | 2000.00 | 8.996 | 30.027 | 0.0000% | 0.0000% | 1.00 | 100.00 | 30.50 |
| B2 | 50 | 5 | 4995.00 | 21.058 | 41.207 | 0.1333% | 0.1333% | 1.00 | 100.00 | 64.75 |
| B2 | 100 | 0 | 6494.17 | 26.657 | 47.254 | 35.8917% | 35.8917% | 1.00 | 100.00 | 66.39 |
| B2 | 160 | 0 | 8719.17 | 15.295 | 41.350 | 46.0208% | 46.0208% | 1.00 | 100.00 | 49.91 |
| B2 | 240 | 0 | 10335.83 | 11.878 | 38.920 | 58.4236% | 58.4236% | 1.00 | 100.00 | 41.75 |
| B4 | 20 | 5 | 2000.00 | 9.262 | 31.120 | 0.0000% | 0.0000% | 1.00 | 100.00 | 49.25 |
| B4 | 50 | 5 | 5000.00 | 22.022 | 30.409 | 0.0000% | 0.0000% | 1.00 | 100.00 | 71.00 |
| B4 | 100 | 5 | 9992.50 | 16.438 | 31.943 | 0.1000% | 0.1000% | 1.00 | 100.00 | 53.47 |
| B4 | 160 | 5 | 15885.83 | 11.797 | 33.509 | 0.9062% | 0.9062% | 1.00 | 100.00 | 38.28 |
| B4 | 240 | 0 | 23460.00 | 8.616 | 34.675 | 2.2778% | 2.2778% | 1.00 | 100.00 | 28.42 |
| B8 | 20 | 5 | 2000.00 | 9.165 | 31.361 | 0.0000% | 0.0000% | 1.00 | 100.00 | 41.54 |
| B8 | 50 | 5 | 5000.00 | 21.999 | 32.728 | 0.2667% | 0.2667% | 1.00 | 100.00 | 70.10 |
| B8 | 100 | 5 | 9999.17 | 16.366 | 31.713 | 0.0000% | 0.0000% | 1.00 | 100.00 | 53.20 |
| B8 | 160 | 5 | 15997.50 | 11.737 | 25.705 | 0.0208% | 0.0208% | 1.00 | 100.00 | 38.05 |
| B8 | 240 | 5 | 23961.67 | 7.779 | 28.271 | 0.2326% | 0.2326% | 1.00 | 100.00 | 25.43 |
| C | 20 | 5 | 2000.00 | 34.006 | 83.586 | 0.0000% | 0.0000% | 1.00 | 100.13 | 27.71 |
| C | 50 | 5 | 5000.00 | 70.079 | 128.152 | 0.0000% | 0.0000% | 1.98 | 198.41 | 64.56 |
| C | 100 | 5 | 10000.00 | 67.951 | 115.325 | 0.0000% | 0.0000% | 3.56 | 356.11 | 45.96 |
| C | 160 | 5 | 16000.00 | 62.661 | 107.351 | 0.0000% | 0.0000% | 5.25 | 524.73 | 32.91 |
| C | 240 | 0 | 11110.83 | 100.415 | 222.611 | 0.1701% | 69.3542% | 3.44 | 343.54 | 18.97 |
| D | 20 | 5 | 2000.00 | 41.175 | 94.719 | 0.0000% | 0.0000% | 1.00 | 100.21 | 64.79 |
| D | 50 | 5 | 5000.00 | 67.316 | 128.370 | 0.0000% | 0.0000% | 1.91 | 191.39 | 60.39 |
| D | 100 | 5 | 9998.33 | 69.834 | 115.208 | 0.0000% | 0.0000% | 3.65 | 365.20 | 47.97 |
| D | 160 | 5 | 15999.17 | 63.308 | 109.023 | 0.0000% | 0.0000% | 5.28 | 528.31 | 33.32 |
| D | 240 | 5 | 23981.67 | 60.550 | 113.261 | 0.1042% | 0.1042% | 7.53 | 752.59 | 24.24 |

## Paired differences from A0

Median of mode minus A0 within the same load and repetition. Failure rates are worst rounds.

| Mode | Req/s | Δ ACK events/s | Δ p99 ms | A0 failure | Mode failure |
| --- | ---: | ---: | ---: | ---: | ---: |
| A | 20 | -8.33 | -30.084 | 58.5833% | 0.8333% |
| A | 50 | +2101.67 | — (n=0) | 100.0000% | 58.4833% |
| A | 100 | +2509.17 | — (n=0) | 100.0000% | 74.9333% |
| A | 160 | +2834.17 | — (n=0) | 100.0000% | 82.3177% |
| A | 240 | +3092.50 | — (n=0) | 100.0000% | 87.1667% |
| B2 | 20 | +0.00 | -53.140 | 58.5833% | 0.0000% |
| B2 | 50 | +4995.00 | — (n=0) | 100.0000% | 0.1333% |
| B2 | 100 | +6494.17 | — (n=0) | 100.0000% | 35.8917% |
| B2 | 160 | +8719.17 | — (n=0) | 100.0000% | 46.0208% |
| B2 | 240 | +10335.83 | — (n=0) | 100.0000% | 58.4236% |
| B4 | 20 | +0.00 | -51.913 | 58.5833% | 0.0000% |
| B4 | 50 | +5000.00 | — (n=0) | 100.0000% | 0.0000% |
| B4 | 100 | +9992.50 | — (n=0) | 100.0000% | 0.1000% |
| B4 | 160 | +15885.83 | — (n=0) | 100.0000% | 0.9062% |
| B4 | 240 | +23460.00 | — (n=0) | 100.0000% | 2.2778% |
| B8 | 20 | +0.00 | -51.519 | 58.5833% | 0.0000% |
| B8 | 50 | +5000.00 | — (n=0) | 100.0000% | 0.2667% |
| B8 | 100 | +9999.17 | — (n=0) | 100.0000% | 0.0000% |
| B8 | 160 | +15997.50 | — (n=0) | 100.0000% | 0.0208% |
| B8 | 240 | +23961.67 | — (n=0) | 100.0000% | 0.2326% |
| C | 20 | +0.00 | -13.313 | 58.5833% | 0.0000% |
| C | 50 | +5000.00 | — (n=0) | 100.0000% | 0.0000% |
| C | 100 | +10000.00 | — (n=0) | 100.0000% | 0.0000% |
| C | 160 | +16000.00 | — (n=0) | 100.0000% | 0.0000% |
| C | 240 | +11110.83 | — (n=0) | 100.0000% | 69.3542% |
| D | 20 | +0.00 | -11.568 | 58.5833% | 0.0000% |
| D | 50 | +5000.00 | — (n=0) | 100.0000% | 0.0000% |
| D | 100 | +9998.33 | — (n=0) | 100.0000% | 0.0000% |
| D | 160 | +15999.17 | — (n=0) | 100.0000% | 0.0000% |
| D | 240 | +23981.67 | — (n=0) | 100.0000% | 0.1042% |

## A0 transaction time

Median of each stage’s round shares. Separate medians need not sum to 100%.

| Req/s | Begin | Raw through flush | Manifest | Commit |
| --- | ---: | ---: | ---: | ---: |
| 20 | 0.15% | 88.35% | 0.38% | 11.12% |
| 50 | — (n=0) | — (n=0) | — (n=0) | — (n=0) |
| 100 | — (n=0) | — (n=0) | — (n=0) | — (n=0) |
| 160 | — (n=0) | — (n=0) | — (n=0) | — (n=0) |
| 240 | — (n=0) | — (n=0) | — (n=0) | — (n=0) |

## Shared commits against B8

B8 commits each request separately. The table subtracts B8 from each
grouped mode in the same repetition, then takes the median of those five
differences. It includes the highest load both modes sustained for each
comparison and a common load of 160 requests/s. Failure columns show
each mode's worst round. A difference between the two standalone medians
can differ from the median paired difference.

| Mode | Req/s | Δ ACK events/s | Δ p99 ms | Δ CPU ms/1k | B8 failure | Grouped failure |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| C | 160 | +3.33 | +81.750 | −3.08 | 0.0208% | 0.0000% |
| D | 160 | +2.50 | +83.087 | −4.66 | 0.0208% | 0.0000% |
| D | 240 | +25.00 | +84.467 | −4.52 | 0.2326% | 0.1042% |

At 240 requests/s D grouped 7.53 requests per transaction by the median
of the round means. Across 144,000 scheduled requests per mode, D had
105 rejections and two transport errors. B8 had 237 rejections. Both
delivered close to the offered load, so this comparison leaves the
difference in maximum throughput beyond the grid unknown.

## Failure accounting

The [per-round rows](capacity.jsonl) separate warmup and measurement
outcomes. Of 2,394,000 requests due during measurement, 1,555,081
received valid ACKs. Each matched one committed transaction. The rest
include 413,619 HTTP 503 responses, 214,307 timeouts, 117,144 slots
blocked by the client's concurrency limit, 93,819 missed deadlines and
30 transport errors. The throughput numerator counts 1,572,436 ACKs
received inside the windows, including warmup carryover and excluding
late responses as specified in the [client notes](open-loop.md).

- **A0** passed three rounds at 20 requests/s. Round 1 had 1,406
  timeouts and p99 of 4,991.405 ms. Round 5 acknowledged every scheduled
  request but had p99 of 4,112.967 ms. At higher loads no measured ACKs
  arrived. The missing latency, transaction and CPU values reflect that
  empty sample. Timeouts leave commit status unknown.
- **C** missed the 20 ms send-lag limit in all five rounds at 240
  requests/s. Client send lag p99 ranged from 72.167 to 83.386 seconds,
  and 93,819 of 144,000 scheduled requests missed the send window.
  The measured throughput includes substantial warmup carryover. This
  point cannot establish the collector's capacity in isolation.

## Evidence and reproduction

All [25 reserved units](capacity-runs.jsonl) ran on 13–14 December 2026
UTC at revision `13d1704`. Each completed with exit status zero and no
overlapping measurement. Three earlier reservation requests for rounds
3, 4 and 5 at 160 requests/s expired before startup. They yielded no
samples. No started round was discarded or replaced.

The [environment and run commands](protocol.md#environment-and-accounting)
describe the four performance cores for the collector, separate efficiency
cores for the three brokers and client, and the alternating order. The
JSONL contains the original seven summary rows per unit in execution
order. To reproduce the four tables from the highest qualifying rate
through the A0 breakdown, run from the repository root after setup.

```bash
.venv/bin/python -m scripts.ingest_tables capacity docs/evidence/concurrent-ingest/capacity.jsonl
```

For the comparison with B8, pair the rows by `rate` and `repetition`.
Subtract each B8 value for `ack_events_per_second`, `ack_latency_ns.p99`
and `cpu_ms_per_1000_events` from the matching C or D value. Convert
nanoseconds to milliseconds and round only after taking the median.
