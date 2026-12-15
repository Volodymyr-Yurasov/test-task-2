"""Liveness/readiness endpoints and ready-made checks."""

import asyncio
from collections.abc import Awaitable, Callable

from fastapi import APIRouter
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from shopflow_common.telemetry import untraced

Check = Callable[[], Awaitable[None]]


def db_check(engine: AsyncEngine) -> Check:
    async def check() -> None:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))

    return check


def amqp_check(url: str) -> Check:
    async def check() -> None:
        import aio_pika

        conn = await aio_pika.connect(url, timeout=2)
        await conn.close()

    return check


async def _run(check: Check, limit: float) -> bool:
    try:
        async with asyncio.timeout(limit):
            await check()
    except Exception:
        return False
    return True


def health_router(checks: dict[str, Check], timeout: float = 2.0) -> APIRouter:
    router = APIRouter()

    @router.get("/health/live")
    async def live() -> dict[str, str]:
        return {"status": "ok"}

    @router.get("/health/ready")
    async def ready() -> JSONResponse:
        names = list(checks)
        # Probes run every few seconds: their DB/broker calls must not become root traces.
        with untraced():
            results = await asyncio.gather(*(_run(checks[n], timeout) for n in names))
        status = {n: ("ok" if r else "fail") for n, r in zip(names, results, strict=True)}
        failed = [n for n, r in zip(names, results, strict=True) if not r]
        if failed:
            return JSONResponse(
                {"status": "unavailable", "checks": status, "failed": failed}, status_code=503
            )
        return JSONResponse({"status": "ok", "checks": status})

    return router
