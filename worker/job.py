"""One job, from its signed URL to its last event."""
import asyncio
import tempfile
import time

import httpx

import telemetry
from worker import bus, models, ops
from worker.audio import RATE, decode, is_silent, split
from worker.errors import BadAudio, Permanent, Temporary

MAX_DOWNLOAD = 26 * 1024 * 1024
FAILED = "The model could not process this audio. Safe to retry."


async def download(http, url, file):
    """The URL is a credential: errors say what went wrong, never where."""
    try:
        async with http.stream("GET", url) as r:
            if r.status_code >= 500 or r.status_code == 429:
                raise Temporary("storage_unavailable")
            if r.status_code != 200:
                raise Permanent(f"storage answered {r.status_code}: the URL has expired or the audio is gone")
            size = 0
            async for block in r.aiter_bytes():
                size += len(block)
                if size > MAX_DOWNLOAD:
                    raise Permanent("the audio is larger than an upload can be")
                file.write(block)
    except httpx.HTTPError:
        raise Temporary("storage_unavailable") from None
    file.flush()


async def transcribe_chunks(http, cfg, job, samples, publish):
    """Every chunk's segment, in order, and an Output naming the model. Each chunk is published as it
    finishes; the first error cancels the rest."""
    chunks = split(samples, cfg.chunk_min_seconds, cfg.chunk_max_seconds)
    await publish(bus.audio_ready(job, duration_ms(samples), len(chunks)))
    slots = asyncio.Semaphore(cfg.chunk_concurrency)
    used = models.Output("", cfg.asr_model, cfg.asr_revision)

    async def one(index, start, end):
        nonlocal used
        text = ""
        async with slots:
            if not is_silent(samples[start:end]):  # Whisper invents text for silence
                out = await models.process(http, cfg, samples[start:end], job["task"])
                text = out.text
                if text:
                    used = out
        segment = {"start": round(start / RATE, 2), "end": round(end / RATE, 2), "text": text}
        await publish(bus.chunk_done(job, index, segment))
        return segment

    try:
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(one(i, *c)) for i, c in enumerate(chunks)]
    except* Exception as errors:
        raise first(errors) from None
    return [t.result() for t in tasks], used


def first(group):
    return first(group.exceptions[0]) if isinstance(group, BaseExceptionGroup) else group


def duration_ms(samples) -> int:
    return max(1, round(len(samples) * 1000 / RATE))


async def run(http, cfg, job, publish):
    """Raises BadAudio, Temporary or Permanent when there's no result."""
    await publish(bus.started(job))
    with tempfile.TemporaryFile() as file:
        with telemetry.span("download audio"):
            await download(http, job["audio_url"], file)
        with telemetry.span("decode audio"), ops.DECODE_SECONDS.time():
            samples = await decode(file)
    segments, used = await transcribe_chunks(http, cfg, job, samples, publish)
    spoken = [s for s in segments if s["text"]]
    await publish(bus.done(job, models.join(s["text"] for s in spoken), spoken, duration_ms(samples),
                           used.model, used.revision))


async def handle(http, cfg, job, publish, retry):
    """Run a job and report how it ended. When this returns, the job may be acked: its last event, or
    its retry, is safely with the broker."""
    began = time.monotonic()

    def ended(how, msg, level="WARNING", **fields):
        ops.JOBS.labels(how).inc()
        telemetry.log(msg, level, attempt=job["attempt"], seconds=round(time.monotonic() - began, 3), **fields)

    try:
        await run(http, cfg, job, publish)
    except BadAudio as e:
        ended("bad_audio", "the audio can't be used", reason=e.code)
        await publish(bus.failed(job, e.code, e.message))
    except Permanent as e:
        ended("failed", "job failed", "ERROR", reason=str(e))
        await publish(bus.failed(job, "inference_failed", FAILED))
    except Temporary as e:
        if job["attempt"] >= bus.MAX_ATTEMPTS:
            ended("failed", "job failed; giving up", "ERROR", reason=str(e))
            await publish(bus.failed(job, "inference_failed", FAILED))
        else:
            ended("retried", "job failed; trying again later", reason=str(e))
            await publish(bus.retrying(job, str(e)))
            await retry(job)
    else:
        ended("done", "job done", "INFO")
