# Collector fault results

All 21 checks for cases 3–5 passed on 2026-12-12. Across the seven
isolated stacks, clients received 49 acknowledgements for 4,900 events.
Kafka, the indexed archive and ClickHouse agreed on 56 manifests for
5,600 raw records. The seven retries after a lost response account for
the extra 700 records. Each stack classified all 100 repeated events
as duplicates and kept one cleaned record per distinct event ID.

In every check, missing acknowledged events, missing archive records,
pending receipts, duplicate cleaned events, duplicate business keys and
differences from disk replay were all zero. These checks cover identical
retries within the deduplication window. They do not measure capacity or
recovery time.

## Cases 3–5

Each table entry under a case gives **HTTP 202 / HTTP 503** counts,
including retries. Each mode also had one disconnect in case 3 and one
read timeout in case 5. The health column gives the original collector's
probe status after replacement. Group sizes count requests per committed
transaction in case 4, including the replacement's final request.

| Mode | 3. Kill and restart | 4. Replace producer | 5. Retry after timeout | Health | Group sizes |
| --- | ---: | ---: | ---: | ---: | --- |
| A0 | 1 / 0 | 5 / 1 | 1 / 0 | 200 | 1, 1, 1, 1, 1 |
| A | 1 / 0 | 5 / 4 | 1 / 1 | 503 | 1, 1, 1, 1, 1 |
| B2 | 1 / 0 | 5 / 4 | 1 / 0 | 503 | 1, 1, 1, 1, 1 |
| B4 | 1 / 0 | 5 / 4 | 1 / 0 | 503 | 1, 1, 1, 1, 1 |
| B8 | 1 / 0 | 5 / 8 | 1 / 0 | 503 | 1, 1, 1, 1, 1 |
| C | 1 / 0 | 5 / 1 | 1 / 0 | 503 | 4, 1 |
| D | 1 / 0 | 5 / 1 | 1 / 1 | 503 | 3, 1, 1 |

- **Case 3.** After a kill between raw flush and commit, retrying the
  interrupted request produced exactly one committed copy in each mode.
- **Case 4.** The replacement committed successfully. All attempted
  writes to fenced producers returned 503. A0's old health endpoint
  continued to return 200. C and D retained separate manifests for
  every request even when several shared a commit.
- **Case 5.** A timeout after commit left two committed copies after
  retry, with distinct manifests. Each client saw only one ACK.
  Those retries produced no duplicate business results.

## Evidence and reproduction

[Raw rows](fault-functional.jsonl) concatenate the seven unit logs
(`rows.jsonl`) in table order. HTTP attempts and group sizes are per
case. Archive, classification and replay counts accumulate within each
stack. Use only the case 5 snapshot from each mode for final totals.
The [fault protocol](fault-protocol.md) describes the checks. Follow the
`fault-<mode>` loop in the [matrix protocol](protocol.md#reproduction)
to run them. Each mode started with a fresh three-broker cluster.

The runs used revision `a0b7de8eb95cfc4a3b695d8b2cb28315e19b179b`,
Linux 7.0.0-48-generic and Python 3.12.15. The client, collector,
brokers and downstream services shared logical CPUs 24–31 (efficiency
cores), with 128 CPU shares per container.
