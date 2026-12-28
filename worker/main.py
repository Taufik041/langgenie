"""The worker process: takes jobs off the bus until SIGTERM, then finishes the ones it has."""
import asyncio
import logging
import signal
import time
import traceback
from contextlib import suppress

import httpx
from aio_pika import connect_robust
from aio_pika.exceptions import AMQPError, ChannelInvalidStateError
from opentelemetry.trace import SpanKind

import telemetry
from worker import bus, config, job, ops

RECONNECT_MAX = 30  # seconds between first-connect attempts, at most
PUBLISH_SECONDS = 30
GOODBYE_SECONDS = 5  # for telling the bus we are leaving: it may be gone
BUS_ERRORS = (AMQPError, ChannelInvalidStateError, ConnectionError, TimeoutError)


class BusLost(Exception):
    """A message couldn't be confirmed, so the job isn't acked and is delivered again."""


async def connect(url):
    """connect_robust reconnects by itself, but only after a first successful connect. The URL is
    never printed: it holds the password."""
    delay = 1
    while True:
        try:
            return await connect_robust(url)
        except Exception as e:
            telemetry.log("bus connect failed; retrying", "WARNING", error=type(e).__name__, seconds=delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, RECONNECT_MAX)


async def unless(stop, work):
    """The result of work, or None if stop comes first."""
    task, stopped = asyncio.ensure_future(work), asyncio.create_task(stop.wait())
    await asyncio.wait({task, stopped}, return_when=asyncio.FIRST_COMPLETED)
    stopped.cancel()
    if task.done():
        return task.result()
    task.cancel()
    await asyncio.wait({task})
    return None


async def goodbye(leaving):
    """Without a connection these wait for the next one, which may never come."""
    with suppress(*BUS_ERRORS):
        await asyncio.wait_for(leaving, GOODBYE_SECONDS)


def where(e):
    """The lines an error came through: its text could hold the URL or the transcript."""
    return [f"{f.filename}:{f.lineno}" for f in traceback.extract_tb(e.__traceback__)[-5:]]


class Worker:
    def __init__(self, cfg, conn, http):
        self.cfg, self.conn, self.http = cfg, conn, http
        self.tasks = set()
        self.consumers = []
        self.stopping = False
        self.out = None
        self.connected = asyncio.Event()
        conn.reconnect_callbacks.add(self.on_reconnect)
        conn.close_callbacks.add(self.on_close)

    def on_reconnect(self, *_):
        telemetry.log("bus connection is back")
        self.connected.set()

    def on_close(self, *_):
        telemetry.log("bus connection closed", "WARNING")
        self.connected.clear()

    def ready(self):
        return self.connected.is_set() and bool(self.consumers)

    async def start(self):
        self.out = await self.conn.channel(publisher_confirms=True, on_return_raises=True)
        await bus.declare(self.out)
        for name, slots in ((bus.JOBS_QUEUE, self.cfg.concurrency), (bus.BATCH_QUEUE, self.cfg.batch_concurrency)):
            ch = await self.conn.channel()
            await ch.set_qos(prefetch_count=slots)  # also the limit on jobs at once: each is acked when it ends
            queue = await ch.declare_queue(name, durable=True, arguments=bus.QUEUES[name])

            async def on_message(msg, queue_name=name):
                if self.stopping:
                    return  # not acked, so it goes to another worker when we disconnect
                task = asyncio.create_task(self.take(msg, queue_name))
                self.tasks.add(task)
                task.add_done_callback(self.tasks.discard)

            self.consumers.append((queue, await queue.consume(on_message)))
            ops.SLOTS.labels(name).set(slots)
            telemetry.log("consuming", queue=name, at_once=slots)
        self.connected.set()

    async def stop(self):
        """Take no more jobs, and finish the current ones."""
        self.stopping = True
        consumers, self.consumers = self.consumers, []
        await asyncio.gather(*(goodbye(queue.cancel(tag)) for queue, tag in consumers))
        while self.tasks:
            telemetry.log("stopping: finishing the current jobs", jobs=len(self.tasks))
            await asyncio.wait(self.tasks)

    async def send(self, exchange, key, body):
        """Publish, waiting out a reconnect. Giving up at once would hand the job back to a broker
        that delivers it again at once, until its delivery limit fails a job that did no harm."""
        deadline = time.monotonic() + PUBLISH_SECONDS
        while True:
            try:
                await exchange.publish(bus.message(body), routing_key=key, timeout=PUBLISH_SECONDS)
                return
            except BUS_ERRORS as e:
                if time.monotonic() > deadline:
                    raise BusLost(type(e).__name__) from None
                await asyncio.sleep(1)

    async def publish(self, event):
        await self.send(self.out.default_exchange, bus.EVENTS_QUEUE, event)

    async def take(self, msg, queue_name):
        parsed = bus.parse_job(msg.body)
        parent = (msg.headers or {}).get(telemetry.HEADER)
        with (telemetry.job(parsed["job_id"] if parsed else ""), ops.RUNNING.labels(queue_name).track_inprogress(),
              telemetry.span("run job", SpanKind.CONSUMER, parent, attempt=parsed["attempt"] if parsed else 0)):
            await self.settle(msg, parsed, queue_name)

    async def settle(self, msg, parsed, queue_name):
        """Run the job, and tell the broker what to do with its message."""
        try:
            if parsed is None:
                # the dead queue: if it names a job, the gateway fails it
                telemetry.log("refused a message it doesn't understand", "ERROR", bytes=len(msg.body))
                await msg.reject(requeue=False)
                return

            async def retry(j):
                name = bus.RETRIES[min(j["attempt"], len(bus.RETRIES)) - 1]
                exchange = await self.out.get_exchange(name, ensure=False)
                await self.send(exchange, queue_name, {**j, "attempt": j["attempt"] + 1})

            await job.handle(self.http, self.cfg, parsed, self.publish, retry)
            await msg.ack()
        except (BusLost, *BUS_ERRORS) as e:
            telemetry.log("lost the bus during a job; it will be delivered again", "WARNING", error=type(e).__name__)
            # usually the delivery went with the connection; if only the confirm was lost, give it back
            with suppress(*BUS_ERRORS):
                await msg.nack(requeue=True)
        except Exception as e:
            # a bug, so no retry
            telemetry.log("unexpected error", "ERROR", error=type(e).__name__, at=where(e))
            ops.JOBS.labels("crashed").inc()
            await msg.reject(requeue=False)


async def main():
    telemetry.setup("worker")
    cfg = config.from_env()
    for name in ("aio_pika", "aiormq"):  # a traceback for every failed reconnect; Worker says it in a line
        logging.getLogger(name).setLevel(logging.CRITICAL)
    stop = asyncio.Event()
    for s in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(s, stop.set)
    telemetry.log("starting", speech_model=cfg.asr_model, translation=cfg.translate_mode)
    worker = None
    serving = asyncio.create_task(ops.serve(cfg.ops_port, lambda: worker is not None and worker.ready()))
    conn = await unless(stop, connect(cfg.bus_url))
    if conn is not None:
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(cfg.model_timeout, connect=10)) as http:
                worker = Worker(cfg, conn, http)
                await unless(stop, worker.start())
                await stop.wait()
                await worker.stop()
        finally:
            await goodbye(conn.close())
    serving.cancel()
    telemetry.log("stopped")
    await asyncio.to_thread(telemetry.flush)


if __name__ == "__main__":
    asyncio.run(main())
