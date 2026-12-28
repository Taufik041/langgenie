import asyncio

import httpx

from worker import ops


async def test_health_and_metrics(unused_tcp_port):
    ready = False
    ops.JOBS.labels("done").inc()
    task = asyncio.create_task(ops.serve(unused_tcp_port, lambda: ready))
    await asyncio.sleep(0.1)
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{unused_tcp_port}") as http:
        assert (await http.get("/healthz")).status_code == 200
        assert (await http.get("/readyz")).status_code == 503
        ready = True
        assert (await http.get("/readyz")).status_code == 200
        assert 'langgenie_worker_jobs_total{ending="done"}' in (await http.get("/metrics")).text
        assert (await http.get("/other")).status_code == 404
    task.cancel()
