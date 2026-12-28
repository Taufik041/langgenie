#!/usr/bin/env bash
# Start what the services need (Postgres, RabbitMQ, object storage) and wait until it answers.
# `docker compose up` starts the services too.
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose up -d --wait postgres rabbitmq minio
for _ in $(seq 30); do
    curl -fs http://localhost:9100/minio/health/live >/dev/null && ready=1 && break
    sleep 1
done
[ "${ready:-}" ] || { echo "object storage is not reachable on :9100" >&2; exit 1; }

cat <<'MSG'
Postgres    localhost:5433
RabbitMQ    localhost:5673   (management: http://localhost:15673)
MinIO       localhost:9100
User and password are "langgenie" (MinIO's password is "langgenie-secret").
MSG
