from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from shopflow_common.auth import JwksVerifier
from shopflow_common.auth.deps import install_verifier
from shopflow_common.db import make_engine, session_factory
from shopflow_common.health import amqp_check, db_check, health_router
from shopflow_common.logging import configure_logging
from shopflow_common.metrics import metrics_router
from shopflow_common.telemetry import fastapi_telemetry, setup_telemetry

from catalog.api import internal, products
from catalog.settings import Settings


def create_app(settings: Settings | None = None, verifier: JwksVerifier | None = None) -> FastAPI:
    settings = settings or Settings()
    configure_logging(settings.service_name)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        engine = make_engine(settings.resolved_database_url())
        app.state.engine = engine
        app.state.sessions = session_factory(engine)
        if settings.telemetry_enabled:
            setup_telemetry(None, settings.service_name, engine)
        try:
            yield
        finally:
            await engine.dispose()

    app = FastAPI(
        title="ShopFlow catalog",
        lifespan=lifespan,
        telemetry=fastapi_telemetry(settings.telemetry_enabled),
    )
    app.state.settings = settings
    install_verifier(app, verifier or JwksVerifier(settings.jwks_url))
    if settings.telemetry_enabled:
        setup_telemetry(app, settings.service_name, None)

    async def check_db() -> None:
        await db_check(app.state.engine)()

    async def check_broker() -> None:
        # Resolved lazily: the AMQP URL comes from a secret that need not exist at import time.
        await amqp_check(settings.resolved_amqp_url())()

    app.include_router(health_router({"db": check_db, "broker": check_broker}))
    app.include_router(metrics_router())
    app.include_router(internal.router)
    app.include_router(products.router)
    return app


app = create_app()
