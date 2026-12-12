#!/usr/bin/env bash
# Start a fresh, isolated three-process lab and retire only its Compose stack.
set -euo pipefail
: "${ADPULSE_LAB_DIR:?set a fresh absolute data directory}" "${ADPULSE_CPUSET:?set allowed CPUs}"
export COMPOSE_DISABLE_ENV_FILE=1 COMPOSE_PROJECT_NAME=opad
root=$ADPULSE_LAB_DIR
[[ $root = /* && $root != / ]]
compose=(docker compose -p opad -f deployment/compose.yaml -f deployment/compose.ingest.yaml -f deployment/compose.ingest-quorum.yaml)
up=(up -d --no-build --pull never --wait --wait-timeout 420)
case "${1:-}" in
    up|brokers)
        [[ -z $(docker ps -aq --filter label=com.docker.compose.project=opad) ]]
        mkdir -m 700 "$root"
        mkdir "$root"/{kafka,broker-2,broker-3}
        setfacl -m u:1000:rwx "$root"/{kafka,broker-2,broker-3}
        "${compose[@]}" "${up[@]}" kafka broker-2 broker-3
        if [[ $1 = up ]]; then
            mkdir "$root"/{postgres,clickhouse,clickhouse-logs,archive,connect,connect-logs,flink}
            setfacl -m u:1001:rwx "$root"/{connect,connect-logs}
            "${compose[@]}" "${up[@]}" taskmanager-1 taskmanager-2 sink archive
        fi
        ;;
    down)
        source_dir=$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/var/lib/kafka/data"}}{{.Source}}{{end}}{{end}}' opad-kafka-1)
        [[ $source_dir = "$root/kafka" ]]
        "${compose[@]}" down
        ;;
    *) echo "usage: bash scripts/ingest_lab.sh up|brokers|down" >&2; exit 2 ;;
esac
