# Developing langgenie

## Running the parts

`docker compose up -d --build` runs everything. To work on one part, start what it needs and run it
yourself:

```bash
scripts/dev_up.sh       # Postgres :5433, RabbitMQ :5673 (management :15673), MinIO :9100
```

Everything local uses the user and password `langgenie` (MinIO's password is `langgenie-secret`).

The gateway, with a fake worker instead of the models:

```bash
cd gateway
export DATABASE_URL=postgres://langgenie:langgenie@localhost:5433/langgenie
export BUS_URL=amqp://langgenie:langgenie@localhost:5673/
export S3_ENDPOINT=http://localhost:9100 S3_ACCESS_KEY=langgenie S3_SECRET_KEY=langgenie-secret
export INTERNAL_TOKEN=dev-internal-token
go run ./cmd/gateway
go run ./cmd/fakeworker   # another terminal: answers every job with a made-up transcript
```

## Tests

```bash
cd gateway && go test -race ./...         # needs scripts/dev_up.sh
cd gateway && go test -short ./...        # only what runs offline

python3.12 -m venv .venv && . .venv/bin/activate
pip install -r worker/requirements.txt -r model/requirements.txt -r requirements-dev.txt
pytest -q && ruff check .                 # needs ffmpeg
```

Each Go test makes its own database, virtual host and bucket on the local services, so tests run in
parallel and leave your data alone. The Python tests use stand-in models and download nothing.

`scripts/smoke.sh [audio file]` goes through the real API: it signs up, makes a key, and prints a
transcript and a translation. `GATEWAY_URL` and `INTERNAL_TOKEN` point it at another gateway.

`scripts/restart_test/run.py` restarts RabbitMQ and Postgres while requests pour in, then checks that
every accepted job finished and was charged exactly once. It takes a minute or two, uses a
stand-in model, and runs in a Compose project of its own, so it can run next to your local stack and
leaves nothing behind. It needs only Docker and Python 3.

## Settings

The model settings are explained in [`.env.example`](../.env.example). The rest:

| Gateway | Default | |
|---|---|---|
| `DATABASE_URL`, `BUS_URL` | | Required |
| `INTERNAL_TOKEN` | | Required. Guards `/app/v1`; shared with the web server |
| `S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY` | | Required |
| `S3_SIGN_ENDPOINT` | `S3_ENDPOINT` | Object storage as the workers reach it. Signed URLs name this host |
| `S3_BUCKET`, `S3_REGION` | `langgenie`, `us-east-1` | |
| `LISTEN_ADDR`, `OPS_ADDR` | `:8080`, `:9090` | The API; health and metrics |
| `WAIT_TIMEOUT_SECONDS` | `120` | How long a request waits for its result |

| Worker | Default | |
|---|---|---|
| `BUS_URL`, `ASR_URL`, `ASR_MODEL` | | Required |
| `WORKER_CONCURRENCY`, `WORKER_BATCH_CONCURRENCY` | `2`, `1` | Jobs at once, and async jobs at once on top |
| `CHUNK_CONCURRENCY` | `3` | Chunks of one job sent to the model at once |
| `MODEL_TIMEOUT_SECONDS` | `300` | For one call to the model |
| `OPS_PORT` | `9091` | Health and metrics |

All three services also read the standard OpenTelemetry variables. With
`OTEL_EXPORTER_OTLP_ENDPOINT` empty, tracing is off. `OTEL_TRACES_SAMPLER` and
`OTEL_TRACES_SAMPLER_ARG` record only some of the traces.

## Health and metrics

The gateway and the worker have `/healthz` (the process is alive), `/readyz` (it can work) and
`/metrics` (Prometheus) on their own port, which should stay inside the deployment. The gateway is
ready without RabbitMQ, because it can still accept jobs. The model server has `/health` and
`/metrics` on its only port.

Label values are few and fixed: never a job, a key, an email or a workspace. A new metric with labels
should create its series at the start, or a graph can't tell zero from missing.

## Monitoring

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://tempo:4318 docker compose --profile monitoring up -d
scripts/smoke.sh                  # some traffic
scripts/check_dashboards.py       # runs every panel's query, and lists the empty ones
scripts/check_monitoring.sh       # checks the configuration and tests the alerts, as CI does
```

| | |
|---|---|
| Grafana | http://localhost:3001 (user `admin`, password `admin` or `GRAFANA_PASSWORD`) |
| Prometheus | http://localhost:9092 |
| Alertmanager | http://localhost:9093 |

To keep it on, uncomment the two monitoring lines in `.env`. Without the endpoint, everything works
except traces. What the stack has in it is in [architecture.md](architecture.md#monitoring).

Everything is in `deploy/monitoring/`. The dashboards are read-only in Grafana: to change one, save a
copy there, edit it, and export it over the JSON file. After changing an alert, change its test in
`prometheus/rules.test.yml` and its section in [runbook.md](runbook.md). The Helm chart uses the same
files, through symbolic links.

Logs are JSON, one object a line, with `job_id` and `trace_id` where there is one. Never log an
error's text without knowing what can be in it: log its type.
