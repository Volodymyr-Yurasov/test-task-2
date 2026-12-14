import os

os.environ.setdefault("TELEMETRY_ENABLED", "false")  # before orders.main is imported
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
import pytest_asyncio
import respx
from alembic import command
from alembic.config import Config
from orders.runner import SagaRunner
from orders.settings import Settings
from orders_support import (
    CATALOG,
    HMAC_KEY,
    PAYMENTS,
    Clock,
    Fake,
    HookedExecutor,
    Tokens,
    make_runner,
    running_app,
)
from shopflow_common.db import make_engine, session_factory
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine
from testcontainers.community.postgres import PostgresContainer

SERVICE_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="session")
def pg_url() -> Iterator[str]:
    with PostgresContainer("postgres:16", driver="asyncpg") as pg:
        yield pg.get_connection_url()


@pytest.fixture(scope="session")
def migrated(pg_url: str) -> str:
    cfg = Config(str(SERVICE_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(SERVICE_ROOT / "alembic"))
    cfg.set_main_option("sqlalchemy.url", pg_url.replace("%", "%%"))
    command.upgrade(cfg, "head")  # real migration, not create_all
    return pg_url


@pytest.fixture
def settings(migrated: str) -> Settings:
    return Settings(
        database_url=migrated,
        amqp_url="amqp://unused:unused@localhost:1/",
        jwks_url="http://identity/jwks",
        telemetry_enabled=False,
        hmac_key=HMAC_KEY,
        client_secret="unused",
        catalog_url=CATALOG,
        payments_url=PAYMENTS,
    )


@pytest.fixture
def tokens() -> Tokens:
    return Tokens()


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest_asyncio.fixture
async def engine(settings: Settings) -> AsyncIterator[AsyncEngine]:
    eng = make_engine(settings.database_url)
    async with eng.begin() as conn:
        await conn.execute(
            text(
                "TRUNCATE saga_steps, sagas, order_lines, orders, processed_callbacks, outbox, "
                "outbox_aggregate_seq, idempotency_keys, inbox, consumer_position CASCADE"
            )
        )
    yield eng
    await eng.dispose()


@pytest.fixture
def fake() -> Iterator[Fake]:
    f = Fake()
    with respx.mock(assert_all_called=False) as router:
        f.install(router)
        yield f


@pytest_asyncio.fixture
async def app(
    settings: Settings, tokens: Tokens, engine: AsyncEngine, clock: Clock, fake: Fake
) -> AsyncIterator[Any]:
    async with running_app(settings, tokens, clock) as application:
        yield application


@pytest_asyncio.fixture
async def client(app: Any) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://orders") as c:
        yield c


@pytest_asyncio.fixture
async def executor(fake: Fake) -> AsyncIterator[HookedExecutor]:
    async with (
        httpx.AsyncClient(base_url=CATALOG) as catalog,
        httpx.AsyncClient(base_url=PAYMENTS) as payments,
    ):
        yield HookedExecutor(catalog, payments)


@pytest.fixture
def runner(engine: AsyncEngine, executor: HookedExecutor, clock: Clock) -> SagaRunner:
    return make_runner(session_factory(engine), executor, clock, owner="runner-a")
