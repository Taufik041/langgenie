# Runbook

One section for each alert: what it means, what to check, and how to fix it. The rules are in
`deploy/monitoring/prometheus/rules.yml`. Commands are for Compose, run where the stack was started;
on Kubernetes, use `kubectl logs`, `kubectl rollout restart` and `kubectl scale` on the same parts.

Good to know in any incident: **accepted jobs are safe.** They are in Postgres, and go on when what
was broken is back. Jobs that aren't finished an hour after they were made fail with `timeout` (async
ones after a day), and a failed job is never charged.

Start with the **Overview** dashboard, then **Pipeline**. For one bad request, search the logs in
Grafana for its `request_id`, and open the trace from a log line.

## LanggenieGatewayDown

**Means:** no gateway answers, or none can reach Postgres. The API is down for everyone.

**Check**
- `docker compose ps gateway postgres`: is one stopped or restarting?
- `docker compose logs --tail 50 gateway`: a gateway that can't start says which setting is wrong, or
  that it waits for Postgres or object storage.
- `langgenie_postgres_up` in Prometheus: 0 means the gateway runs and Postgres is the trouble. Look at
  its logs and at the free disk space.

**Fix**
- Start what is stopped: `docker compose up -d`.
- If it began with a deploy, go back to the previous image (`TAG`). Migrations only add things, so
  the previous version runs on the newer database.
- Postgres out of connections: fewer gateway replicas, or a higher `max_connections`.

## LanggenieHighErrorRate

**Means:** more than 5% of requests get a 5xx, or more than 5% of jobs fail for reasons that aren't
the audio's.

**Check**
- "Requests by route and status" on Overview. `502` is a job that failed, `503` is Postgres or object
  storage that couldn't be reached, `504` is a job that took over 120 seconds.
- "Failures a minute, by code": `inference_failed` points at the model, `timeout` at the queue.
- The logs: `{service="gateway"} |= "ERROR"` and `{service="worker"} |= "job failed"`. The `reason`
  says what went wrong.

**Fix**
- `502`: see [LanggenieModelServerDown](#langgeniemodelserverdown). If the model server is up, the
  reason in the worker's log is its answer, for example that the model isn't loaded: `ASR_MODEL` must
  be the same for both.
- `503`: bring back Postgres or object storage. Clients can safely repeat these requests.
- `504`: see [LanggenieQueueWaitTooLong](#langgeniequeuewaittoolong).

## LanggenieNoWorkers

**Means:** jobs wait in a queue, and no worker is connected to it.

**Check**
- `docker compose ps worker` and `docker compose logs --tail 50 worker`.
- "bus connect failed" in the log: the worker runs but can't reach RabbitMQ. Check `BUS_URL`, and for
  a worker on another machine, the private network.

**Fix**
- `docker compose up -d worker`. The waiting jobs start at once, oldest first.
- On Kubernetes with KEDA: `kubectl describe scaledobject`. If KEDA can't reach RabbitMQ, it doesn't
  scale. Scale by hand until it can.

## LanggenieQueueWaitTooLong

**Means:** workers are connected but don't keep up, or are stuck. An interactive job has waited over a
minute, and its caller gives up at 120 seconds; or an async job has waited over two hours.

**Check**
- "Jobs in progress" on Pipeline. At the slots line: there is simply more work than room.
- "Model call time" and "Requests at the model". Many waiting at the model: the model is the limit,
  and more workers won't help.
- "Attempts a minute, by ending". Many `retried`: calls to the model fail and are repeated.

**Fix**
- The workers are the limit: `docker compose up -d --scale worker=3`, or a higher
  `WORKER_CONCURRENCY`.
- The model is the limit: a GPU, or vLLM ([deploy.md](deploy.md#vllm)).
- One client sends too much: lower its plan with `gateway admin plan`.
- Nothing moves although there is room: `docker compose kill worker`, then `docker compose up -d
  worker`. Its jobs were never acked, so they are taken again. A plain restart waits for them first.

## LanggenieOutboxNotDraining

**Means:** the gateway accepts jobs but can't hand them to RabbitMQ, or can't sign their audio URLs.
Nothing is lost, but nothing new runs.

**Check**
- `docker compose ps rabbitmq` and `docker compose logs --tail 50 rabbitmq`. Look for a memory or disk
  alarm: RabbitMQ then refuses messages.
- `{service="gateway"} |= "outbox"` in the logs: the `error` says what fails.

**Fix**
- Start RabbitMQ, or free disk space or memory. The outbox drains by itself within seconds.
- If the queues were made with other settings (`PRECONDITION_FAILED` in the log), delete the queue it
  names once it is empty. The gateway makes it again.

## LanggenieDeadLetters

**Means:** a job was delivered five times and never finished, because its worker died each time.
RabbitMQ gave up on it and the gateway marked it failed. The other jobs are fine.

**Check**
- `{service="gateway"} |= "dead-lettered"` gives the `job_id`. Search the logs for that.
- Was a worker killed for its memory? `docker inspect --format '{{.State.OOMKilled}}' <container>`, or
  `kubectl describe pod`.
- "unexpected error" in the worker's log is a bug: `at` names the lines.

**Fix**
- Out of memory: more memory, or a lower `WORKER_CONCURRENCY`.
- A bug: keep the audio, which stays in object storage for a day under `audio/<job_id>`, to reproduce
  it. It is a customer's recording: treat it that way, and delete it afterwards.
- The alert ends by itself 15 minutes after the last one. The customer wasn't charged, and can send
  the file again.

## LanggenieModelServerDown

**Means:** Prometheus can't reach a model server. Workers try each job five times over a few minutes,
and then fail it.

**Check**
- `docker compose ps model` and `docker compose logs --tail 50 model`.
- The first start downloads the models, and the server answers only when they are loaded: wait for
  "model loaded".
- Killed for its memory, or out of GPU memory after changing to a larger model?
- vLLM or a model server on another machine: is its address in `prometheus/targets/`
  ([deploy.md](deploy.md#monitoring))? If its metrics can't be reached at all, this alert says nothing
  about the model: silence it in Alertmanager.

**Fix**
- `docker compose up -d model`.
- If it began with a new `ASR_MODEL` or `MT_MODEL`, put the old one back and run
  `docker compose up -d`.
- If it will take long, `docker compose stop worker`. Jobs then wait instead of failing, and async
  ones can wait a day.

## LanggenieDiskNearlyFull

**Means:** less than 10% of a disk is free. When it is full, Postgres stops, and the API with it.

**Check**
- `df -h` and `docker system df -v`: which volume grows?

**Fix**
- Old images and build cache: `docker image prune` and `docker builder prune`.
- Monitoring data: Prometheus keeps at most 5 GB, and Loki and Tempo seven days. Shorten these in
  `deploy/monitoring/`.
- Audio is deleted a day after its job ends. If it isn't, look for "sweep" in the gateway's log.
- Postgres: a larger disk. The event log is kept for good.
