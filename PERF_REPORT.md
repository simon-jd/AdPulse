# Disk-backed reference replay

Median time for a complete 200,000-event replay fell **32.1%**, from **47.168 s to 32.014 s**. Pooled throughput increased 48.9%. This is the offline reference calculation used for reconciliation. Kafka ingestion and Flink serving have separate benchmarks.

## Reproduce

From a full clone with `uv` installed, use a new result path.

```sh
make setup && .venv/bin/python scripts/oracle_replay.py 4aafa200b251bc95ea9211078f15d43c9efd3cec dbb5ed5fba1ffb46e952bf38986ccb25ec470f3e --output artifacts/perf/reproduced.json
```

The existing scaling generator builds 83 mixed-schema batches across three logical partitions. Each batch uses 1,000 generated users and seed 10,000 plus its index. Generation is untimed. All file checksums and the manifest fingerprint must match before replay. A separate 512-user run warms the process. Each measured run verifies archive coverage, indexes packets into fresh SQLite files, computes the full release, fingerprints ordered outputs, commits and closes both databases. Reopening each database for `PRAGMA quick_check` is an untimed integrity check. New database files do not imply a cold OS page cache.

[Raw observations](docs/evidence/oracle-replay.json) include exact source revisions, profiles and repeat-level results. The runner extracts the requested Git trees and launches a fresh process with `PYTHONHASHSEED=0` for each observation on Apple M3 Pro (6 performance and 6 efficiency cores, 36 GB), macOS 27.0.1 (26A434), CPython 3.12.14 (Clang 22.1.3). Six pairs alternate order at unchanged load. Each process has a separate warmup and untimed output checks. The two profile runs are excluded from these statistics.

| Metric | Before `4aafa20` | After `dbb5ed5` | Change |
| --- | ---: | ---: | ---: |
| Median wall time (s) | 47.168 | 32.014 | -32.1% |
| Sample SD (s) | 1.192 | 1.256 | +5.3% |
| P50 (s) | 47.142 | 31.503 | -33.2% |
| P95 / P99 / P99.9 (s) | 49.378 | 33.967 | -31.2% |
| Pooled events/s | 4,183.3 | 6,230.0 | +48.9% |
| Median CPU time (s) | 46.414 | 31.067 | -33.1% |
| Median peak RSS (MiB) | 168.3 | 200.7 | +19.3% |
| Archive verification and indexing (s) | 6.782 | 6.756 | -0.4% |
| Calculation (s) | 38.571 | 23.404 | -39.3% |
| Ordered output hashing (s) | 1.834 | 1.852 | +1.0% |

The candidate was faster in 6 of six pairs (two-sided exact sign test p = 0.03125, assuming independent pairs). Percentiles use nearest rank. With six complete jobs per revision P95, P99 and P99.9 all equal the observed maximum. They are descriptive, with too few jobs for rare-tail estimates. Stage medians can differ from the median total. RSS is the process lifetime high-water mark.

The runtime used SQLite 3.53.1, Python jsonschema 4.23.0 and the pinned jsonschema-rs 0.66.1 binary wheel. A single worker executed the complete workload with the repository's existing durability settings. The two output databases occupied 634,044,416 bytes in each replay.

## Profile and implementation

The pre-change profile spent 38.36 of 47.21 seconds in calculation. Of 22,343 mutually exclusive 2 ms stack samples, 7,961 landed in schema validation, 4,467 in aggregation and 5,842 elsewhere in the calculation loop (81.8% combined). The hypothesis was that compiling the fixed schema once would avoid Python keyword dispatch on successful rows.

A Draft 2020-12 validator now handles the success path for flat dictionaries of ordinary strings and signed 64-bit integers. For errors, unsupported Python values or encoding problems, the original validator still produces the ordered error paths and messages. The same schema and rules drive both paths. No event result is cached. Schema validation fell from 35.6% to 1.6% of samples. Aggregation, SQLite access and archive handling now account for most of the remaining work. Interpreter sampling can miss time in uninterrupted native calls, so the stage clocks provide the primary elapsed-time breakdown.

The added binary dependency and higher peak memory are the main costs. Invalid rows can require both validators. This speedup depends on the input mix.

## Validation

The full replays matched on release metadata, 163,580 clean events and the ordered SHA-256 digests for 200,146 quality entries, 63,392 metric rows and 27,626 associations. Differential tests mutate mixed events with Unicode boundaries, oversized integers, missing fields, nested values and multiple errors.

```sh
make verify
```

The local verification passed lint, 137 Python tests and 10 Java tests on JDK 17. The fault-report test supplies a Linux CPU affinity fixture so it can exercise failure persistence on macOS. The live broker and container acceptance workflow is separate from these measurements.
