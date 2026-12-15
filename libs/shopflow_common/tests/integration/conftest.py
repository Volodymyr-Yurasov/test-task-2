import asyncio
from collections.abc import AsyncIterator, Iterator

import aio_pika
import pytest
import pytest_asyncio
from rabbit_support import EXCHANGE, Rabbit
from shopflow_common.messaging.inbox import inbox_tables
from shopflow_common.outbox import outbox_tables
from sqlalchemy import MetaData
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from testcontainers.community.postgres import PostgresContainer


@pytest.fixture(scope="session")
def pg_url() -> Iterator[str]:
    with PostgresContainer("postgres:16", driver="asyncpg") as pg:
        yield pg.get_connection_url()


async def _declare_events_exchange(url: str) -> None:
    conn = await aio_pika.connect(url)
    try:
        ch = await conn.channel()
        await ch.declare_exchange(EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True)
    finally:
        await conn.close()


@pytest.fixture(scope="session")
def rabbit() -> Iterator[Rabbit]:
    r = Rabbit()
    with r.container:
        # The compose broker declares it from definitions.json; without it here, a test whose
        # relay publishes before any other test declared the exchange fails on its own.
        asyncio.run(_declare_events_exchange(r.url))
        yield r


@pytest_asyncio.fixture
async def session_maker(pg_url: str) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(pg_url)
    md = MetaData()
    outbox_tables(md)
    inbox_tables(md)
    async with engine.begin() as conn:
        await conn.run_sync(md.drop_all)
        await conn.run_sync(md.create_all)
    yield async_sessionmaker(engine, expire_on_commit=False)
    await engine.dispose()
