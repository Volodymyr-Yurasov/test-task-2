import asyncio

import httpx
import pytest
from gateway.domain.breaker import CircuitBreaker, CircuitOpen

pytestmark = pytest.mark.unit


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def resp(status: int) -> httpx.Response:
    return httpx.Response(status, request=httpx.Request("GET", "http://up/x"))


async def ok() -> httpx.Response:
    return resp(200)


async def five_hundred() -> httpx.Response:
    return resp(500)


async def conn_error() -> httpx.Response:
    raise httpx.ConnectError("refused")


async def timeout() -> httpx.Response:
    raise httpx.ReadTimeout("slow")


def make(clock: Clock) -> CircuitBreaker:
    return CircuitBreaker("orders", failure_threshold=5, reset_timeout=30, clock=clock)


async def test_breaker_opens_after_5_failures_and_half_opens():
    clock = Clock()
    br = make(clock)
    for i in range(4):
        assert (await br.call(five_hundred)).status_code == 500
        assert br.state == "closed" and br.failures == i + 1
    assert (await br.call(five_hundred)).status_code == 500
    assert br.state == "open"
    assert br.snapshot() == {"state": "open", "failures": 5, "opened_at": 1000.0}

    calls = 0

    async def counted() -> httpx.Response:
        nonlocal calls
        calls += 1
        return resp(200)

    with pytest.raises(CircuitOpen) as exc:
        await br.call(counted)
    assert calls == 0
    assert exc.value.upstream == "orders" and exc.value.retry_after == 30

    clock.now += 29.5
    with pytest.raises(CircuitOpen) as exc:
        await br.call(counted)
    assert exc.value.retry_after == 1  # ceil, never 0
    clock.now += 0.5
    assert br.state == "half_open"
    assert (await br.call(counted)).status_code == 200
    assert calls == 1
    assert br.state == "closed" and br.failures == 0
    assert br.snapshot()["opened_at"] is None


async def test_half_open_probe_failure_reopens():
    clock = Clock()
    br = make(clock)
    for _ in range(5):
        with pytest.raises(httpx.ConnectError):
            await br.call(conn_error)
    assert br.state == "open"
    clock.now += 30
    with pytest.raises(httpx.ReadTimeout):
        await br.call(timeout)
    assert br.state == "open"
    assert br.snapshot()["opened_at"] == clock.now  # timer restarted
    clock.now += 10
    with pytest.raises(CircuitOpen) as exc:
        await br.call(ok)
    assert exc.value.retry_after == 20


async def test_breaker_treats_4xx_as_success():
    br = make(Clock())
    for _ in range(4):
        await br.call(five_hundred)
    for status in (400, 401, 404, 409, 422, 429):
        assert (await br.call(lambda s=status: _status(s))).status_code == status
    assert br.failures == 0 and br.state == "closed"
    for _ in range(10):
        await br.call(lambda: _status(404))
    assert br.state == "closed"


async def _status(s: int) -> httpx.Response:
    return resp(s)


async def test_success_resets_consecutive_failures():
    br = make(Clock())
    for _ in range(4):
        await br.call(five_hundred)
    await br.call(ok)
    for _ in range(4):
        await br.call(five_hundred)
    assert br.state == "closed"


async def test_half_open_admits_only_one_probe_concurrently():
    clock = Clock()
    br = make(clock)
    for _ in range(5):
        await br.call(five_hundred)
    clock.now += 30
    release = asyncio.Event()
    started = 0

    async def slow_probe() -> httpx.Response:
        nonlocal started
        started += 1
        await release.wait()
        return resp(200)

    probe = asyncio.create_task(br.call(slow_probe))
    await asyncio.sleep(0)
    assert started == 1 and br.state == "half_open"
    for _ in range(3):
        with pytest.raises(CircuitOpen) as exc:
            await br.call(slow_probe)
        assert exc.value.retry_after >= 1
    assert started == 1
    release.set()
    assert (await probe).status_code == 200
    assert br.state == "closed"
    assert (await br.call(ok)).status_code == 200


async def test_cancelled_probe_releases_slot_without_verdict():
    clock = Clock()
    br = make(clock)
    for _ in range(5):
        await br.call(five_hundred)
    clock.now += 30

    async def hang() -> httpx.Response:
        await asyncio.sleep(10)
        return resp(200)

    task = asyncio.create_task(br.call(hang))
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert br.state == "half_open"
    assert (await br.call(ok)).status_code == 200
    assert br.state == "closed"


async def test_non_http_errors_are_neutral():
    br = make(Clock())

    async def bug() -> httpx.Response:
        raise ValueError("bug")

    for _ in range(10):
        with pytest.raises(ValueError):
            await br.call(bug)
    assert br.state == "closed" and br.failures == 0
