"""The worker's side of the bus: the topology and the messages. contracts/ is what this and the
gateway are both tested against."""
import json

from aio_pika import DeliveryMode, ExchangeType, Message

import telemetry

VERSION = 1
JOBS_QUEUE = "langgenie.jobs"
BATCH_QUEUE = "langgenie.jobs.batch"
EVENTS_QUEUE = "langgenie.events"
DEAD_QUEUE = "langgenie.dead"

MAX_ATTEMPTS = 5
RETRIES = ["langgenie.retry.5s", "langgenie.retry.20s", "langgenie.retry.60s"]  # then 60s again

_REDELIVER = {"x-dead-letter-exchange": "", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish"}
_JOBS = {"x-queue-type": "quorum", "x-delivery-limit": 5, "x-dead-letter-routing-key": DEAD_QUEUE,
         "x-consumer-timeout": 7_200_000, **_REDELIVER}
_KEEP = {"x-queue-type": "quorum", "x-delivery-limit": -1}
QUEUES = {
    JOBS_QUEUE: _JOBS,
    BATCH_QUEUE: _JOBS,
    EVENTS_QUEUE: _KEEP,
    DEAD_QUEUE: _KEEP,
    **{name: {"x-queue-type": "quorum", "x-message-ttl": ttl, **_REDELIVER}
       for name, ttl in zip(RETRIES, (5_000, 20_000, 60_000), strict=True)},
}


async def declare(ch):
    for name, arguments in QUEUES.items():
        await ch.declare_queue(name, durable=True, arguments=arguments)
    for name in RETRIES:
        exchange = await ch.declare_exchange(name, ExchangeType.FANOUT, durable=True)
        await (await ch.get_queue(name)).bind(exchange, routing_key="")


def parse_job(body) -> dict | None:
    """The job, or None if it isn't one this version understands."""
    try:
        job = json.loads(body)
    except ValueError:
        return None
    if not isinstance(job, dict) or job.get("version") != VERSION:
        return None
    types = {"job_id": str, "attempt": int, "task": str, "with_timestamps": bool, "audio_url": str}
    if any(not isinstance(job.get(k), t) for k, t in types.items()) or job["task"] not in ("transcribe", "translate"):
        return None
    return job


def make_event(job_id, key, type, payload) -> dict:
    return {"version": VERSION, "job_id": job_id, "key": key, "type": type, "payload": payload}


def started(job):
    return make_event(job["job_id"], f"started:{job['attempt']}", "job.started", {"attempt": job["attempt"]})


def audio_ready(job, duration_ms, chunks):
    return make_event(job["job_id"], "audio", "audio.ready", {"duration_ms": duration_ms, "chunks": chunks})


def chunk_done(job, index, segment):
    return make_event(job["job_id"], f"chunk:{index}", "chunk.done", {"index": index, **segment})


def retrying(job, reason):
    attempt = job["attempt"] + 1
    return make_event(job["job_id"], f"retrying:{attempt}", "job.retrying", {"attempt": attempt, "reason": reason})


def done(job, transcript, segments, duration_ms, model, revision):
    return make_event(job["job_id"], "done", "job.done", {
        "transcript": transcript, "segments": segments, "duration_ms": duration_ms,
        "model": model, "revision": revision})


def failed(job, code, message):
    return make_event(job["job_id"], "failed", "job.failed", {"code": code, "message": message})


def message(body) -> Message:
    return Message(json.dumps(body, ensure_ascii=False).encode(), content_type="application/json",
                   delivery_mode=DeliveryMode.PERSISTENT, headers=telemetry.carry())
