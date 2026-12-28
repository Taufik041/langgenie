# langgenie

Speech API for Odia. Send a recording, get Odia text or English text, and watch it arrive chunk by
chunk.

```bash
curl -X POST http://localhost:8080/v1/speech-to-text \
  -H "api-subscription-key: YOUR_API_KEY" \
  -F "file=@sample.wav"
```

This is the backend. The website, with the playground and the API docs, is
[langgenie-web](https://github.com/Taufik041/langgenie-web).

## What it does

- **Odia speech to Odia text, or to English text.** WAV, MP3, M4A, OGG, FLAC and WebM, up to 25 MB
  and 30 minutes a file.
- **Wait for the answer, or don't.** A request returns its transcript, or with `async=true` a
  `request_id` at once.
- **Live progress.** Every request has an event stream (Server-Sent Events). Text arrives as each
  chunk finishes, and a dropped connection resumes where it left off.
- **Safe retries.** Send an `Idempotency-Key`, and a repeated request returns the first one instead
  of running and charging again.
- **Accounts, API keys, credit and rate limits.** Billing is by the second of decoded audio, and
  only for requests that succeed.
- **Bring your own model.** Any Whisper-style model on Hugging Face or in a local folder, on the
  bundled model server or on [vLLM](https://github.com/vllm-project/vllm), chosen in `.env`.

## Architecture

```mermaid
flowchart LR
  C[API clients] --> G[Gateway<br/>Go]
  W[langgenie-web<br/>Next.js] --> G
  G --> PG[(Postgres<br/>event log)]
  G --> S3[(Object storage<br/>audio)]
  G -- "jobs" --> MQ{{RabbitMQ}}
  MQ -- "jobs" --> K[Worker<br/>Python]
  K -- "events" --> MQ
  MQ -- "events" --> G
  K -- "signed URL" --> S3
  K -- "OpenAI-compatible API" --> M[Model server]
  PG -. "LISTEN / NOTIFY" .-> G
```

- **Gateway** (`gateway/`): the API and all state. It takes uploads, queues jobs, records what
  happens to them, charges for them and streams progress. Run as many as you like.
- **Worker** (`worker/`): decodes the audio, cuts it at quiet points, sends the chunks to the model
  and reports each result. It holds no database or storage credentials.
- **Model server** (`model/`): a small OpenAI-compatible server for one speech model and one
  translation model, on a CPU or a small GPU.
- **Postgres** holds the event log; **RabbitMQ** carries jobs to the workers and events back.

One request:

```mermaid
sequenceDiagram
  actor C as Client
  participant G as Gateway
  participant S as Object storage
  participant DB as Postgres
  participant Q as RabbitMQ
  participant K as Worker
  participant M as Model server

  C->>G: POST /v1/speech-to-text
  G->>S: the audio
  G->>DB: job + job.created + outbox row (one transaction)
  G->>Q: publish the outbox row
  Q->>K: job, with a signed audio URL
  K->>S: read the audio
  loop each chunk
    K->>M: transcribe
    K->>Q: chunk.done
    Q->>G: chunk.done
    G->>DB: event + NOTIFY
  end
  K->>Q: job.done, then ack the job
  Q->>G: job.done
  G->>DB: event + status + charge (one transaction)
  DB-->>G: NOTIFY, to whichever gateway is waiting
  G-->>C: the transcript
```

The longer version is in [docs/architecture.md](docs/architecture.md).

## Engineering highlights

- **The event log is the source of truth.** Everything that happens to a job is a numbered row.
  Results, live progress and reconnects all read it, so a client can resume from the last event it
  saw, on any gateway.
- **A job and its message can't disagree.** The job, its first event and an outbox row are written
  in one transaction. A loop publishes the outbox with publisher confirms, so a job accepted while
  RabbitMQ is down simply goes out later.
- **Every message may arrive twice.** Each event has a key that is unique within its job, so a
  repeat changes nothing. Workers ack a job only after its last event is confirmed: kill one
  mid-job and another finishes it.
- **Charged once, or not at all.** The charge is in the transaction that finishes the job, behind a
  unique constraint. Money is integer micro-rupees, and the balance always equals the sum of the
  ledger.
- **A poison job can't take the workers down.** A job that keeps killing its worker is
  dead-lettered after a few deliveries, and the gateway marks it failed.
- **The model is configuration.** No model name or language token is in the code. Each finished job
  records the exact model and revision that produced it.
- **Cut-off answers are noticed.** Whisper writes at most 448 tokens and spells Odia out in bytes, so
  dense speech can fill that before a chunk ends. Chunks are kept short, and one that still runs out
  of room is split and run again, down to about four seconds. Both the bundled server and vLLM report
  this; a server that doesn't is refused, rather than risk text going missing unseen.
- **Tested against the real thing.** The bus, the event log and billing are tested on real
  Postgres, RabbitMQ and object storage, with several gateways at once and the race detector on.

- **Every job can be followed.** One trace covers the request, the queue, the worker and each model
  call. Metrics, logs, traces, dashboards and tested alerts come as an optional Compose profile.

## Monitoring

`docker compose --profile monitoring up -d` adds Prometheus, Alertmanager, Grafana, Loki and Tempo.
**Overview** answers whether it is healthy, how much traffic there is, how long jobs take and what is
queued:

![The Overview dashboard](docs/images/overview.png)

**Pipeline** shows the queues, the workers, the model server, Postgres and RabbitMQ:

![The Pipeline dashboard](docs/images/pipeline.png)

Both show sample traffic with a stand-in model, not measurements. A slow point on a graph opens its
trace, and the trace its logs. Setup is in [docs/deploy.md](docs/deploy.md#monitoring), and
[docs/runbook.md](docs/runbook.md) has a section for each alert.

## Running it locally

You need Docker. The first start builds the images and downloads the models, a few gigabytes.

```bash
cp .env.example .env
docker compose up -d
scripts/smoke.sh        # signs up, makes a key, sends a recording, prints the text
```

The gateway is on http://localhost:8080. For the website, follow
[langgenie-web](https://github.com/Taufik041/langgenie-web)'s README with
`GATEWAY_URL=http://localhost:8080`. Working on the code, and the tests, are in
[docs/dev.md](docs/dev.md); production, with Compose or Helm, is in [docs/deploy.md](docs/deploy.md).

## Changing the model

Edit `.env` and run `docker compose up -d`:

```bash
ASR_MODEL=chandan3007/Whisper-small-oriya   # any Whisper-style Hugging Face repo
ASR_MODEL=/models/my-odia                   # or a folder: put it in ./models/my-odia
```

One line changes both the model server and the worker. `.env.example` explains the rest: pinning a
revision, gated repos, chunk length, and translating with the speech model itself
(`TRANSLATE_MODE=direct`) instead of with a second model. Odia isn't one of Whisper's languages, so
fine-tunes differ in the language token they expect. If a model answers in another script, look at
`ASR_LANGUAGE` first.

## Project structure

| Path | What's in it |
|---|---|
| `gateway/` | The Go service: accounts, keys, jobs, the event log, credit, live updates, migrations |
| `worker/` | The Python worker: bus loop, audio, model client |
| `model/` | The model server |
| `contracts/` | JSON Schemas for the bus messages, with examples both languages test against |
| `infra/` | Dockerfiles |
| `deploy/` | The production Compose files, the Helm chart and the monitoring stack |
| `telemetry/` | JSON logs and tracing for the two Python services |
| `scripts/` | The local stack, a smoke test, a restart test, and checks of the monitoring |
| `docs/` | Architecture, development, deployment and the runbook |

## Limits

- 25 MB and 30 minutes a file. There is no live microphone streaming: record first, then send.
- Timestamps are per segment, not per word. They come from where the audio was cut.
- English comes from translating the Odia transcript, unless `TRANSLATE_MODE=direct`, so a mistake
  in the transcript carries over.
- The bundled model server runs one request at a time. For more, use vLLM.
- There are no payments, email or Google sign-in. Credit is added with `gateway admin credit`.

## Licences

The models are not part of this repository and have their own licences. Check the one you use.

| Model | Used for | Licence |
|---|---|---|
| [auro/whisper-cli-small-or](https://huggingface.co/auro/whisper-cli-small-or) | Speech, by default | Apache 2.0 |
| [facebook/nllb-200-distilled-600M](https://huggingface.co/facebook/nllb-200-distilled-600M) | Translation, by default | CC BY-NC 4.0: **non-commercial use only** |

To use langgenie commercially, replace the translation model (`MT_MODEL`), or use a speech model
that translates by itself (`TRANSLATE_MODE=direct`).

`scripts/sample.mp3` is from [FLEURS](https://huggingface.co/datasets/google/fleurs) by Google,
CC BY 4.0, converted to MP3.
