import os

os.environ.setdefault("TELEMETRY_ENABLED", "false")  # before payments.main is imported
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from alembic import command
from alembic.config import Config
from payments.settings import Settings
from payments_support import Tokens, running_app
from shopflow_common.db import make_engine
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
        hmac_key="test-hmac-key",
        timeout_hang_seconds=0.6,
        chaos_cache_ttl_seconds=0.0,
    )


@pytest.fixture
def tokens() -> Tokens:
    return Tokens()


@pytest_asyncio.fixture
async def engine(settings: Settings) -> AsyncIterator[AsyncEngine]:
    eng = make_engine(settings.database_url)
    yield eng
    await eng.dispose()


@pytest_asyncio.fixture
async def app(settings: Settings, tokens: Tokens, engine: AsyncEngine) -> AsyncIterator[object]:
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "TRUNCATE payment_ops, payments, chaos_config, outbox, outbox_aggregate_seq, "
                "idempotency_keys CASCADE"
            )
        )
    async with running_app(settings, tokens) as application:
        yield application


@pytest_asyncio.fixture
async def client(app: object) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app)  # type: ignore[arg-type]
    async with httpx.AsyncClient(transport=transport, base_url="http://payments") as c:
        yield c
