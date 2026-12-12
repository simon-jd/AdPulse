# Collector integration baseline

On 2026-12-12, the blocking collector at `1256198` acknowledged 492 records in
five requests on a fresh single-broker stack. All 492 were archived and
classified. Both the smoke check with client receipt IDs and a separate disk
reconciliation matched ClickHouse on 179 metric keys and 74 associations.
[Selected fields from both reports](smoke.json) include the generator seed.
This checks wiring and correctness only. It gives no throughput, fault recovery
or replicated durability result.

The run used Linux 7.0.0-48-generic, CPUs 24–31 (efficiency cores), 128 CPU
shares per container, Compose 5.3.1, Python 3.12.15 and Java 21 for the host
build. The runtime used Kafka 3.9.0 with three partitions and one replica,
Flink 1.20.5 and the images in `deployment/compose.yaml`. The overlay mounts
the current sources and job JAR read-only over cached images. The Python
runtime matched `requirements.lock`. All ten Java tests passed.

## Reproduce from the repository root

Use a fresh checkout and artifact directory, the cached images above and an
unused Compose project called `opad`. Set `ADPULSE_LAB_DIR` to a new absolute
directory and `ADPULSE_CPUSET` to the allowed CPU list. The ACLs grant the
container users access to their bind mounts. The default smoke generator
uses 200 users in the mixed scenario and chooses a new seed on every run.

```bash
set -eu
export ADPULSE_LAB_DIR ADPULSE_CPUSET COMPOSE_PROJECT_NAME=opad COMPOSE_DISABLE_ENV_FILE=1
d=${ADPULSE_LAB_DIR:?}
: "${ADPULSE_CPUSET:?}"
compose="docker compose -p opad -f deployment/compose.yaml -f deployment/compose.ingest.yaml"
test -z "$($compose ps -aq)"
mkdir -m 700 "$d"
mkdir "$d"/{kafka,postgres,clickhouse,clickhouse-logs,archive,connect,connect-logs,flink,inspection,prometheus,alertmanager,grafana}
setfacl -m u:1000:rwx "$d"/kafka
setfacl -m u:1001:rwx "$d"/{connect,connect-logs}
setfacl -m u:65534:rwx "$d"/{prometheus,alertmanager}
setfacl -m u:472:rwx "$d"/grafana

make setup
make up COMPOSE="$compose" UP_FLAGS="--no-build --pull never --wait-timeout 420"
export ADPULSE_FLINK_URL=http://127.0.0.1:27581 ADPULSE_COLLECTOR_URL=http://127.0.0.1:27588
export CLICKHOUSE_URL=http://127.0.0.1:27523 S3_ENDPOINT=http://127.0.0.1:27500
export KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:27592 ADPULSE_REFERENCE_BACKEND=disk
POSTGRES_DSN=$($compose config --format json | .venv/bin/python -c '
import json, sys
dsn = json.load(sys.stdin)["services"]["bootstrap"]["environment"]["POSTGRES_DSN"]
print(dsn.replace("@postgres:5432/", "@127.0.0.1:27532/"))')
export POSTGRES_DSN
make smoke
make reconcile OUTPUT=artifacts/step0-reconcile.json
make down COMPOSE="$compose"
```

The original run invoked `make java-test` separately, then `make -o java-test up`
to reuse that build. On failure, use the same `make down COMPOSE="$compose"`
command. It leaves bind mounts intact. Start with fresh data for another run
because bootstrap protects validated releases against empty-state restarts.
