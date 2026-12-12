# Single-slot admission

On 2026-12-12, mode A admitted one of 50 simultaneous valid requests. All 49
other requests returned 503 with `Retry-After: 1` while the commit was held.
Nine concurrent health probes returned ready. The admitted request received
202 with the matching receipt manifest hash after the commit was released.

## Controlled tests

Run `make lint test` after `make setup`. The [admission tests](../../../tests/test_collector_admission.py)
exercise the ASGI endpoint with a stub Kafka producer. A barrier synchronizes
the callers and a separate event holds the commit. Cancelling an HTTP task
during commit leaves the worker in control of the slot. The tests also
exercise fencing during begin, delivery, commit, abort and error callbacks.
A recoverable failure allows another transaction after abort. A fatal error
stops admission until explicit replacement. A busy slot alone leaves health
probes available.

The [disk inspection fixture](../../../tests/test_disk_inspection.py) puts
three receipt manifests and six shuffled raw packets in one archive object.
Both reconciliation paths match all six receipts, and disk replay sorts by
`(received_at, batch_id, index)`, including a timestamp tie. These paths
consume committed records without needing a Kafka transaction ID. The fixture
checks the record format. Actual grouped commits and downstream business
results still need end-to-end verification.

## Broker check

Two in-process FastAPI applications used separate real Kafka producers
with the same transactional ID. The second producer committed, and the
first detected fencing on its next write. Its health probe and next retry
returned 503. After stopping the second application and explicitly replacing
the first producer, a new request committed successfully.

[Recorded response statuses and counts](fencing.json) cover three 202s
and two 503s. The check read both topics from offset zero through all
partition ends with `read_committed`. It matched all three manifest hashes
and all three raw records. The `archived` field is the receipt reconciler's
match count on these Kafka rows. This check excludes the object store,
Flink and ClickHouse. It measures no capacity or recovery time.

The check used Linux 7.0.0-48-generic, host Python 3.12.15, confluent-kafka
2.10.0 and a single Kafka 3.9.0 broker. Both applications and the broker
used CPUs 24–31 (efficiency cores), with 128 CPU shares for the broker.
The [script](check_fencing.py) creates two uniquely named three-partition
topics with one replica each. Use a fresh lab directory and an unused
Compose project as in the [integration check](smoke.md).

```bash
set -eu
export ADPULSE_LAB_DIR ADPULSE_CPUSET COMPOSE_PROJECT_NAME=opad COMPOSE_DISABLE_ENV_FILE=1
: "${ADPULSE_LAB_DIR:?}" "${ADPULSE_CPUSET:?}"
compose="docker compose -p opad -f deployment/compose.yaml -f deployment/compose.ingest.yaml"
test -z "$($compose ps -aq)"
mkdir -m 700 "$ADPULSE_LAB_DIR"
mkdir "$ADPULSE_LAB_DIR/kafka"
setfacl -m u:1000:rwx "$ADPULSE_LAB_DIR/kafka"
trap '$compose down' EXIT
$compose up -d --no-build --pull never --wait --wait-timeout 210 kafka
.venv/bin/python docs/evidence/concurrent-ingest/check_fencing.py
```
