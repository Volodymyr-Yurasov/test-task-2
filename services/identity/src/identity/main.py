from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import redis.asyncio as aioredis
from fastapi import FastAPI
from shopflow_common.db import make_engine, session_factory
from shopflow_common.health import db_check, health_router
from shopflow_common.logging import configure_logging
from shopflow_common.metrics import metrics_router
from shopflow_common.telemetry import fastapi_telemetry, setup_telemetry

from identity.api import auth, jwks, oauth
from identity.domain.keys import Kek, KeyStore
from identity.settings import Settings


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    configure_logging(settings.service_name)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        engine = make_engine(settings.resolved_database_url())
        redis = aioredis.from_url(settings.redis_url, decode_responses=True)
        sessions = session_factory(engine)
        app.state.engine = engine
        app.state.redis = redis
        app.state.sessions = sessions
        app.state.keys = KeyStore(
            sessions, Kek(settings.read_kek()), settings.key_cache_ttl_seconds
        )
        if settings.telemetry_enabled:
            setup_telemetry(None, settings.service_name, engine)
        try:
            yield
        finally:
            await redis.aclose()
            await engine.dispose()

    app = FastAPI(
        title="ShopFlow identity",
        lifespan=lifespan,
        telemetry=fastapi_telemetry(settings.telemetry_enabled),
    )
    app.state.settings = settings
    if settings.telemetry_enabled:
        setup_telemetry(app, settings.service_name, None)

    async def check_db() -> None:
        await db_check(app.state.engine)()

    async def check_redis() -> None:
        await app.state.redis.ping()

    # Identity has no message broker, so unlike the other services readiness checks
    # only the database and Redis (the brute-force limiter), not AMQP.
    app.include_router(health_router({"db": check_db, "redis": check_redis}))
    app.include_router(metrics_router())
    app.include_router(auth.router)
    app.include_router(oauth.router)
    app.include_router(jwks.router)
    return app


app = create_app()
