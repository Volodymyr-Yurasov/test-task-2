from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from shopflow_common.auth import JwksVerifier, ServiceTokenClient
from shopflow_common.auth.deps import install_verifier
from shopflow_common.db import make_engine, session_factory
from shopflow_common.health import amqp_check, db_check, health_router
from shopflow_common.http.client import make_client
from shopflow_common.logging import configure_logging
from shopflow_common.metrics import metrics_router
from shopflow_common.telemetry import fastapi_telemetry, setup_telemetry

from orders.api import admin, callbacks, orders
from orders.runner import Clock, utcnow
from orders.settings import Settings


def create_app(
    settings: Settings | None = None,
    verifier: JwksVerifier | None = None,
    *,
    catalog_client: httpx.AsyncClient | None = None,
    clock: Clock = utcnow,
) -> FastAPI:
    settings = settings or Settings()
    configure_logging(settings.service_name)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        engine = make_engine(settings.resolved_database_url())
        app.state.engine = engine
        app.state.sessions = session_factory(engine)
        own_client = catalog_client is None
        if catalog_client is None:
            tokens = ServiceTokenClient(
                settings.token_url, "orders", settings.resolved_client_secret(), ["catalog:read"]
            )
            app.state.catalog = make_client(
                settings.catalog_url, tokens, timeout=settings.http_timeout_seconds
            )
        else:
            app.state.catalog = catalog_client
        if settings.telemetry_enabled:
            setup_telemetry(None, settings.service_name, engine)
        try:
            yield
        finally:
            if own_client:
                await app.state.catalog.aclose()
            await engine.dispose()

    app = FastAPI(
        title="ShopFlow orders",
        lifespan=lifespan,
        telemetry=fastapi_telemetry(settings.telemetry_enabled),
    )
    app.state.settings = settings
    app.state.clock = clock
    install_verifier(app, verifier or JwksVerifier(settings.jwks_url))
    if settings.telemetry_enabled:
        setup_telemetry(app, settings.service_name, None)

    async def check_db() -> None:
        await db_check(app.state.engine)()

    async def check_broker() -> None:
        await amqp_check(settings.resolved_amqp_url())()

    app.include_router(health_router({"db": check_db, "broker": check_broker}))
    app.include_router(metrics_router())
    app.include_router(orders.router)
    app.include_router(callbacks.router)
    app.include_router(admin.router)
    return app


app = create_app()
