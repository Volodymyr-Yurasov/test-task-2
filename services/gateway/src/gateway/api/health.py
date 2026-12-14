"""GET /health/details: breaker state per upstream and Redis reachability."""

import asyncio
from typing import Any

from fastapi import APIRouter, Request

from gateway.upstreams import Upstream

router = APIRouter()


async def redis_status(request: Request) -> str:
    try:
        async with asyncio.timeout(request.app.state.settings.redis_timeout_seconds * 2):
            await request.app.state.redis.ping()
    except Exception:  # noqa: BLE001 - any failure means "down"
        return "down"
    return "ok"


@router.get("/health/details")
async def details(request: Request) -> dict[str, Any]:
    upstreams: dict[str, Upstream] = request.app.state.upstreams
    return {
        "upstreams": {name: up.breaker.snapshot() for name, up in upstreams.items()},
        "redis": await redis_status(request),
    }
