# langgenie's architecture

This is the longer version of the README's overview: the components, the rules they keep, what
happens to a request, the event log, the bus, and what happens when something breaks.
[dev.md](dev.md) has the settings and commands.

## Components

| Component | Code | What it does |
|---|---|---|
| Gateway | `gateway/` | Go, stdlib `net/http`. The public API, the web server's API, uploads, the event log, credit, limits, live updates. Any number of replicas. |
| Worker | `worker/` | Python. Takes jobs off the bus, decodes and cuts the audio, calls the model, publishes events. Any number of replicas. |
| Model server | `model/` | FastAPI and transformers. `/v1/audio/transcriptions`, `/v1/audio/translations`, `/v1/text/translate`. One request at a time. |
| Postgres | | Accounts, keys, jobs, the event log, the outbox, the credit ledger. `LISTEN/NOTIFY` carries new-event signals between gateways. |
| RabbitMQ | | Jobs to the workers, events back, delayed retries. |
| Object storage | | The audio, for up to a day after its job ends. Anything that speaks S3. |

## Rules the code keeps

- **The event log is the record.** Everything that happens to a job is a row in `job_events`,
  numbered per job. Results and live progress are read from it.
- **Only the gateway touches Postgres.** The worker gets a short-lived signed URL for the audio and
  answers with events. It can run on another machine that reaches only RabbitMQ and that URL.
- **A job and its message can't disagree.** Both are written in one transaction, the message as an
  `outbox` row.
- **Every message may arrive twice.** An event's `key` is unique within its job.
- **Status changes are compare-and-set.** `queued` → `running` → `done` or `failed`, each only from
  the statuses it names. A finished job never changes again.
- **A job is charged once, and only if it succeeded.** The charge is part of the transaction that
  finishes the job. Failed jobs are free.
- **Secrets are not stored or logged.** API keys and session tokens are stored as SHA-256 hashes,
  passwords with argon2id. Keys, signed URLs, audio and transcripts never go to the logs.

## A request

1. **Upload.** The gateway checks the key and the limits, streams the file to a temporary file, and
   puts it in object storage. If any of that fails, there is no job.
2. **The transaction.** The workspace row is locked while its running jobs are counted. The job, its
   `job.created` event and the outbox row are written together.
3. **The outbox.** A loop in every gateway claims rows with `FOR UPDATE SKIP LOCKED`, publishes them
   with publisher confirms, and deletes them once confirmed.
4. **The worker.** It publishes `job.started`, downloads the audio and decodes it with ffmpeg to
   16 kHz mono, with an allowlist of formats, a time limit and a cap on length (`audio.ready`).
   Then it cuts it at the quietest points, skips silence, since Whisper invents text for it, and
   sends a few chunks at once to the model. Each finished chunk is a `chunk.done`.
5. **The end.** `job.done` carries the whole transcript, so a late or lost `chunk.done` never
   affects the result. The worker acks the job only after this event is confirmed.
6. **The charge.** The gateway writes `job.done`, the status, the ledger entry, the new balance and
   `credit.charged` in one transaction.
7. **The answer.** The waiting request subscribed before it checked the job, so a fast result isn't
   missed. After 120 seconds it answers `504 timeout` with the `request_id`, and the job goes on.

## The event log

`job_events (job_id, seq, ts, key, type, payload)`, unique on `(job_id, seq)` and `(job_id, key)`.

| Type | Payload | From |
|---|---|---|
| `job.created` | `{model, source, bytes}` | gateway |
| `job.started` | `{attempt}` | worker |
| `audio.ready` | `{duration_ms, chunks}` | worker |
| `chunk.done` | `{index, start, end, text}` | worker |
| `job.retrying` | `{attempt, reason}` | worker |
| `job.done` | `{transcript, segments, duration_ms, model, revision}` | worker |
| `job.failed` | `{code, message}` | worker or gateway |
| `credit.charged` | `{amount_micro}` | gateway |

Each insert sends `pg_notify('langgenie_events', '<job_id>:<seq>')` in its own transaction. Every
gateway has one connection that listens, and wakes whoever is following that job; they read the new
rows from the table. After a lost connection, everyone re-reads from the last seq they have, so a
missed notification costs nothing. An SSE client does the same with `Last-Event-ID`.

The public stream leaves out which engine model ran. It's in the log, for the operator.

## The bus

Quorum queues, persistent messages, publisher confirms, versioned JSON. The queues are declared from
`contracts/topology.json`, and the messages follow the schemas next to it.

| Queue | Direction | Carries |
|---|---|---|
| `langgenie.jobs` | gateway → worker | Requests someone is waiting on, and the playground |
| `langgenie.jobs.batch` | gateway → worker | `async=true` requests |
| `langgenie.events` | worker → gateway | Everything the worker reports |
| `langgenie.retry.5s`, `.20s`, `.60s` | worker → itself | Delayed retries: TTL queues that dead-letter back to the queue the job came from |
| `langgenie.dead` | broker → gateway | Jobs that kept killing their worker. The gateway marks them failed |

The two job queues have separate slots in each worker, so long async files never hold up someone
who is waiting.

## When something breaks

| What | What happens |
|---|---|
| A worker is killed mid-job | The job was never acked, so another worker gets it. Its repeated events have the same keys and change nothing. |
| A job keeps killing workers | After five deliveries RabbitMQ dead-letters it, and it's marked failed. |
| The model server is down or slow | The job goes to a retry queue, five attempts in all, with `job.retrying` events. |
| The audio is broken | The job fails at once with `invalid_audio`. |
| RabbitMQ is down | Requests are still accepted and wait in the outbox. Workers reconnect by themselves and finish reporting what they had. |
| Postgres is down | The API answers `503`. Events wait on the bus until it's back. |
| A gateway dies while someone waits | The job isn't affected. The client reads it by `request_id`, or repeats the request with its `Idempotency-Key`. |
| Nothing ever answers | The sweep fails jobs past their deadline: an hour, or a day for async ones. |

SIGTERM is graceful in both services. The gateway stops taking requests and lets waiting ones
finish; the worker stops taking jobs and finishes the ones it has.

## Limits and money

Postgres does the counting; there is no Redis.

| | Starter | Pay as you go |
|---|---|---|
| Requests a minute | 60 | 300 |
| At once | 2 | 10 |
| Unfinished async requests | 100 | 100 |

Sign-in and sign-up are limited per email and per client address. The address comes from the web
server, which is the only caller that holds `INTERNAL_TOKEN`.

Prices are per hour of audio: `duration_ms × price_per_hour_micro / 3,600,000`, rounded half up, in
integer micro-rupees. The duration is that of the decoded audio, not what the file claims.

A sweep every 30 seconds fails overdue jobs, deletes audio a day after its job ended, and removes
expired sessions.

## Monitoring

```mermaid
flowchart LR
  G[Gateway] & K[Worker] & M[Model server or vLLM] & Q[RabbitMQ] & P[(Postgres exporter)] -- "/metrics" --> PR[Prometheus]
  G & K & M -- "spans" --> T[Tempo]
  G & K & M -- "JSON logs" --> L[Loki]
  PR --> A[Alertmanager]
  PR & T & L --> GR[Grafana]
```

- **Metrics.** Each service counts its own work. The state of the queues comes from the gateway: jobs
  and the outbox from Postgres at each scrape, messages and consumers from RabbitMQ every few
  seconds. Every gateway reports the same numbers there, so queries take their maximum, not their
  sum.
- **One trace for one job.** The request starts it. Its W3C `traceparent` is stored in the outbox row,
  so it survives an outage, and travels in a header of each bus message and of each call to the
  model server. The worker's events carry it back, so the trace ends where the job does. It isn't
  part of the messages themselves: their schemas don't change. A caller can't choose its trace ID.
- **From a slow request to its cause.** Points on the latency graphs carry a trace ID that opens the
  trace, and the trace opens the logs of all three services.
- **What stays out.** No label, span or log line has a key, a token, a signed URL, audio or a
  transcript. Errors are recorded by type, because their text can quote any of these. Job IDs are in
  logs and traces, never in labels.
- **Off by default.** Tracing needs an endpoint. Without one, or with Tempo down, nothing else changes.

Alerts are in `deploy/monitoring/prometheus/rules.yml`, and [runbook.md](runbook.md) explains each.

## Models

The worker speaks the OpenAI audio API, so `ASR_URL` can be the bundled server or vLLM.
`TRANSLATE_MODE=cascade` transcribes and then translates the text with `MT_MODEL`; `direct` asks the
speech model for English.

- **Chunk length.** Whisper answers with at most 448 tokens. Its vocabulary has no Odia, so each
  letter takes several, and about ten seconds of fast speech fill the answer up. The default is 6 to
  10 seconds a chunk. When an answer was cut off, the worker splits that chunk and runs it again.
- **Knowing it was cut off.** The bundled server says so with `truncated`. vLLM says so only in a
  streamed answer, with `finish_reason: "length"`, so the worker always asks for a stream. A server
  that gives neither is refused: the job fails, and the worker's log says why. Below four seconds a
  full answer means the model is repeating itself, so the worker keeps what it wrote, logs it and
  counts it (`langgenie_cut_off_answers_total{action="kept"}`).
- **Language.** Whisper has no Odia token either. Some fine-tunes were trained with another
  language's token, and some with none. With `ASR_LANGUAGE` empty, the bundled server uses what the
  model's own configuration says. A wrong token gives text in another script.
- **Old fine-tunes.** Some have a missing or outdated `generation_config.json`. `ASR_BASE_MODEL`
  names the model they were tuned from, and its configuration is used.
- **Revisions.** Each finished job records the model and its commit, or for a local folder a
  fingerprint of its weights.
