"""Health and metrics on their own port: /healthz, /readyz and /metrics."""
import asyncio
from contextlib import suppress

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

SECONDS = (.1, .25, .5, 1, 2.5, 5, 10, 20, 40, 80, 160, 300)
MODEL_SECONDS = Histogram("langgenie_model_seconds", "Time of one call to a model server.", ["call", "ok"],
                          buckets=SECONDS)
DECODE_SECONDS = Histogram("langgenie_decode_seconds", "Time to decode an upload.", buckets=SECONDS)
CUT_OFF = Counter("langgenie_cut_off_answers", "Answers that ran out of room: split and run again, or kept.",
                  ["action"])
JOBS = Counter("langgenie_worker_jobs", "Attempts at jobs, by how they ended.", ["ending"])
RUNNING = Gauge("langgenie_worker_jobs_running", "Jobs in progress.", ["queue"])
SLOTS = Gauge("langgenie_worker_slots", "Jobs this worker takes at once.", ["queue"])
for call in ("transcriptions", "translations", "translate"):  # so that a graph starts at zero, not at nothing
    for ok in (True, False):
        MODEL_SECONDS.labels(call, ok)
for action in ("split", "kept"):
    CUT_OFF.labels(action)
for ending in ("done", "bad_audio", "failed", "retried", "crashed"):
    JOBS.labels(ending)


async def serve(port, ready):
    """Answer until cancelled. ready() says whether the worker is taking jobs."""
    async def answer(reader, writer):
        with suppress(ConnectionError, TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            async with asyncio.timeout(5):
                request = await reader.readuntil(b"\r\n\r\n")
                status, kind, body = route(request.split(b" ", 2)[1], ready())
                writer.write(f"HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {len(body)}\r\n"
                             "Connection: close\r\n\r\n".encode() + body)
                await writer.drain()
        writer.close()

    server = await asyncio.start_server(answer, "0.0.0.0", port)
    async with server:
        await server.serve_forever()


def route(path, ready):
    match path:
        case b"/metrics":
            return "200 OK", CONTENT_TYPE_LATEST, generate_latest()
        case b"/healthz":
            return "200 OK", "text/plain", b"ok\n"
        case b"/readyz" if ready:
            return "200 OK", "text/plain", b"ready\n"
        case b"/readyz":
            return "503 Service Unavailable", "text/plain", b"not taking jobs\n"
    return "404 Not Found", "text/plain", b"not found\n"
