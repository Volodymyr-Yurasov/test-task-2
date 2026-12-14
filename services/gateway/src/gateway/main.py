import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

import httpx
import redis.asyncio as aioredis
from fastapi import FastAPI
from shopflow_common.auth import JwksVerifier, ServiceTokenClient
from shopflow_common.auth.deps import install_verifier
from shopflow_common.health import health_router
from shopflow_common.http.client import make_client
from shopflow_common.logging import configure_logging
from shopflow_common.metrics import metrics_router
from shopflow_common.telemetry import setup_telemetry

from gateway.api import aggregate, health, proxy
from gateway.api.errors import install_error_handlers
from gateway.domain.breaker import CircuitBreaker
from gateway.settings import Settings
from gateway.upstreams import Upstream

SERVICE_SCOPES = ["payments:read", "catalog:read"]


def create_app(
    settings: Settings | None = None,
    verifier: JwksVerifier | None = None,
    *,
    clock: Callable[[], float] = time.time,
) -> FastAPI:
    settings = settings or Settings()
    configure_logging(settings.service_name)

    def breaker(name: str) -> CircuitBreaker:
        return CircuitBreaker(
            name,
            failure_threshold=settings.breaker_failure_threshold,
            reset_timeout=settings.breaker_reset_seconds,
            half_open_max=settings.breaker_half_open_max,
            clock=clock,
        )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.redis = aioredis.from_url(
            settings.redis_url,
            decode_responses=True,
            socket_timeout=settings.redis_timeout_seconds,
            socket_connect_timeout=settings.redis_timeout_seconds,
        )
        tokens = ServiceTokenClient(
            settings.token_url, "gateway", settings.resolved_client_secret(), SERVICE_SCOPES
        )
        timeout = settings.proxy_timeout_seconds
        urls = {
            "identity": settings.identity_url,
            "orders": settings.orders_url,
            "catalog": settings.catalog_url,
            "payments": settings.payments_url,
        }
        upstreams = {
            name: Upstream(
                name=name,
                client=httpx.AsyncClient(base_url=url, timeout=timeout),
                breaker=breaker(name),
                service_client=(
                    make_client(url, tokens, timeout=settings.aggregate_timeout_seconds)
                    if name in ("catalog", "payments")
                    else None
                ),
            )
            for name, url in urls.items()
        }
        app.state.upstreams = upstreams
        try:
            yield
        finally:
            for up in upstreams.values():
                await up.aclose()
            await app.state.redis.aclose()

    app = FastAPI(title="ShopFlow gateway", lifespan=lifespan)
    app.state.settings = settings
    install_verifier(app, verifier or JwksVerifier(settings.jwks_url))
    install_error_handlers(app)
    if settings.telemetry_enabled:
        setup_telemetry(app, settings.service_name, None)

    # Readiness has no hard dependencies: with Redis down the gateway still serves (rate
    # limiting fails open, the product cache is bypassed). /health/details shows the detail.
    app.include_router(health_router({}))
    app.include_router(health.router)
    app.include_router(metrics_router())
    app.include_router(proxy.router)
    app.include_router(aggregate.router)
    return app


app = create_app()
