"""The worker process: takes jobs off the bus until SIGTERM, then finishes the ones it has."""
import asyncio
import logging
import signal
from contextlib import suppress

import httpx
from aio_pika import connect_robust
from aio_pika.exceptions import AMQPError, ChannelInvalidStateError

from worker import bus, config, job

RECONNECT_MAX = 30  # seconds between first-connect attempts, at most
CONFIRM_SECONDS = 30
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
            print(f"[worker] bus connect failed ({type(e).__name__}); retrying in {delay}s", flush=True)
            await asyncio.sleep(delay)
            delay = min(delay * 2, RECONNECT_MAX)


class Worker:
    def __init__(self, cfg, conn, http):
        self.cfg, self.conn, self.http = cfg, conn, http
        self.tasks = set()
        self.consumers = []
        self.out = None

    async def start(self):
        self.out = await self.conn.channel(publisher_confirms=True, on_return_raises=True)
        await bus.declare(self.out)
        for name, slots in ((bus.JOBS_QUEUE, self.cfg.concurrency), (bus.BATCH_QUEUE, self.cfg.batch_concurrency)):
            ch = await self.conn.channel()
            await ch.set_qos(prefetch_count=slots)  # also the limit on jobs at once: each is acked when it ends
            queue = await ch.declare_queue(name, durable=True, arguments=bus.QUEUES[name])

            async def on_message(msg, queue_name=name):
                task = asyncio.create_task(self.take(msg, queue_name))
                self.tasks.add(task)
                task.add_done_callback(self.tasks.discard)

            self.consumers.append((queue, await queue.consume(on_message)))
            print(f"[worker] consuming {name}, up to {slots} at once", flush=True)

    async def stop(self):
        """Take no more jobs, and finish the current ones."""
        for queue, tag in self.consumers:
            await queue.cancel(tag)
        while self.tasks:
            print(f"[worker] stopping: finishing {len(self.tasks)} job(s)", flush=True)
            await asyncio.wait(self.tasks)

    async def send(self, exchange, key, body):
        try:
            await exchange.publish(bus.message(body), routing_key=key, timeout=CONFIRM_SECONDS)
        except BUS_ERRORS as e:
            raise BusLost(type(e).__name__) from None

    async def publish(self, event):
        await self.send(self.out.default_exchange, bus.EVENTS_QUEUE, event)

    async def take(self, msg, queue_name):
        parsed = bus.parse_job(msg.body)
        try:
            if parsed is None:
                # the dead queue: if it names a job, the gateway fails it
                print(f"[worker] refused a message it doesn't understand ({len(msg.body)} bytes)", flush=True)
                await msg.reject(requeue=False)
                return

            async def retry(j):
                name = bus.RETRIES[min(j["attempt"], len(bus.RETRIES)) - 1]
                exchange = await self.out.get_exchange(name, ensure=False)
                await self.send(exchange, queue_name, {**j, "attempt": j["attempt"] + 1})

            await job.handle(self.http, self.cfg, parsed, self.publish, retry)
            await msg.ack()
        except (BusLost, *BUS_ERRORS) as e:
            print(f"[worker] lost the bus during a job ({e!r}); it will be delivered again", flush=True)
            # usually the delivery went with the connection; if only the confirm was lost, give it back
            with suppress(*BUS_ERRORS):
                await msg.nack(requeue=True)
        except Exception as e:
            # a bug: only its type is logged, because its text could hold the URL or the transcript
            print(f"[worker] {parsed['job_id']}: unexpected {type(e).__name__}", flush=True)
            await msg.reject(requeue=False)


async def main():
    cfg = config.from_env()
    logging.getLogger("httpx").setLevel(logging.WARNING)  # it logs every URL, and ours are signed
    stop = asyncio.Event()
    for s in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(s, stop.set)
    print(f"[worker] speech model {cfg.asr_model}, translation {cfg.translate_mode}", flush=True)
    conn = await connect(cfg.bus_url)
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(cfg.model_timeout, connect=10)) as http:
            worker = Worker(cfg, conn, http)
            await worker.start()
            await stop.wait()
            await worker.stop()
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
