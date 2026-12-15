import asyncio

import pytest
from shopflow_common.supervisor import supervise

pytestmark = pytest.mark.unit


async def forever(cancelled: list[str], name: str) -> None:
    try:
        await asyncio.Event().wait()
    finally:
        cancelled.append(name)


async def test_requested_stop_exits_0_and_cancels_every_task() -> None:
    stop = asyncio.Event()
    cancelled: list[str] = []
    asyncio.get_running_loop().call_later(0.05, stop.set)
    code = await supervise(
        {"a": forever(cancelled, "a"), "b": forever(cancelled, "b")}, service="t", stop=stop
    )
    assert code == 0
    assert sorted(cancelled) == ["a", "b"]


async def test_a_task_that_raises_exits_1_and_stops_the_others() -> None:
    async def boom() -> None:
        await asyncio.sleep(0.01)
        raise RuntimeError("relay died")

    cancelled: list[str] = []
    code = await supervise(
        {"relay": boom(), "runner": forever(cancelled, "runner")},
        service="t",
        stop=asyncio.Event(),
    )
    assert code == 1
    assert cancelled == ["runner"]


async def test_a_task_that_returns_counts_as_dead() -> None:
    async def quits() -> None:
        return None

    cancelled: list[str] = []
    code = await supervise(
        {"http": quits(), "consumer": forever(cancelled, "consumer")},
        service="t",
        stop=asyncio.Event(),
    )
    assert code == 1
    assert cancelled == ["consumer"]
