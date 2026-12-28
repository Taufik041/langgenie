import asyncio

import pytest

from worker import main


async def forever():
    await asyncio.Event().wait()


async def test_stop_interrupts_waiting_for_the_bus():
    stop = asyncio.Event()
    asyncio.get_running_loop().call_later(0.05, stop.set)
    assert await asyncio.wait_for(main.unless(stop, forever()), 2) is None


async def test_unless_passes_results_and_errors_on():
    async def fails():
        raise ValueError

    assert await main.unless(asyncio.Event(), asyncio.sleep(0, "connected")) == "connected"
    with pytest.raises(ValueError):
        await main.unless(asyncio.Event(), fails())


async def test_goodbye_gives_up(monkeypatch):
    monkeypatch.setattr(main, "GOODBYE_SECONDS", 0.05)
    await asyncio.wait_for(main.goodbye(forever()), 2)
