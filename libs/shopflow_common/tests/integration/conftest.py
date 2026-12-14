from collections.abc import AsyncIterator, Iterator

import pytest
import pytest_asyncio
from rabbit_support import Rabbit
from shopflow_common.messaging.inbox import inbox_tables
from shopflow_common.outbox import outbox_tables
from sqlalchemy import MetaData
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from testcontainers.community.postgres import PostgresContainer


@pytest.fixture(scope="session")
def pg_url() -> Iterator[str]:
    with PostgresContainer("postgres:16", driver="asyncpg") as pg:
        yield pg.get_connection_url()


@pytest.fixture(scope="session")
def rabbit() -> Iterator[Rabbit]:
    r = Rabbit()
    with r.container:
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
