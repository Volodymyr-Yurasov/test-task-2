import asyncio

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from shopflow_common.health import health_router

pytestmark = pytest.mark.unit


async def _ok() -> None:
    return None


async def _fail() -> None:
    raise RuntimeError("down")


async def _slow() -> None:
    await asyncio.sleep(10)


def _client(checks) -> TestClient:  # type: ignore[no-untyped-def]
    app = FastAPI()
    app.include_router(health_router(checks, timeout=0.2))
    return TestClient(app)


def test_live_always_ok() -> None:
    r = _client({"db": _fail}).get("/health/live")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


def test_ready_ok() -> None:
    r = _client({"db": _ok, "amqp": _ok}).get("/health/ready")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"
    assert set(r.json()["checks"]) == {"db", "amqp"}


def test_ready_returns_503_when_check_fails() -> None:
    r = _client({"db": _ok, "amqp": _fail}).get("/health/ready")
    assert r.status_code == 503
    assert r.json()["failed"] == ["amqp"]


def test_ready_times_out_slow_check() -> None:
    r = _client({"db": _slow}).get("/health/ready")
    assert r.status_code == 503
    assert r.json()["failed"] == ["db"]


def test_ready_checks_run_untraced() -> None:
    from opentelemetry.instrumentation.utils import is_instrumentation_enabled

    seen: list[bool] = []

    async def probe() -> None:
        seen.append(is_instrumentation_enabled())

    app = FastAPI()
    app.include_router(health_router({"db": probe}))
    assert TestClient(app).get("/health/ready").status_code == 200
    assert seen == [False]  # probes every few seconds must not create root traces
