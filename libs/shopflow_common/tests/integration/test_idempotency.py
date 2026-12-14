import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta

import pytest
import pytest_asyncio
from shopflow_common.idempotency import (
    IdempotencyStore,
    IdempotencyTables,
    InProgress,
    Mismatch,
    New,
    Replay,
    idempotency_tables,
)
from sqlalchemy import MetaData, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

pytestmark = pytest.mark.integration

SM = async_sessionmaker[AsyncSession]
H1 = "a" * 64
H2 = "b" * 64


@pytest_asyncio.fixture
async def env(pg_url: str) -> AsyncIterator[tuple[SM, IdempotencyStore, IdempotencyTables]]:
    engine = create_async_engine(pg_url, pool_size=30)
    md = MetaData()
    tables = idempotency_tables(md)
    async with engine.begin() as conn:
        await conn.run_sync(md.drop_all)
        await conn.run_sync(md.create_all)
        await conn.execute(text("DROP TABLE IF EXISTS side_effects"))
        await conn.execute(text("CREATE TABLE side_effects (id serial PRIMARY KEY, tag text)"))
    yield async_sessionmaker(engine, expire_on_commit=False), IdempotencyStore(tables), tables
    await engine.dispose()


async def _handle(
    sm: SM, store: IdempotencyStore, principal: str, key: str, h: str, body: object
) -> object:
    """begin -> side effect -> complete -> commit, all in ONE transaction."""
    async with sm() as session, session.begin():
        result = await store.begin(session, principal, key, h)
        if isinstance(result, New):
            await session.execute(text("INSERT INTO side_effects (tag) VALUES (:t)"), {"t": key})
            await asyncio.sleep(0.05)  # widen the race window
            await store.complete(session, principal, key, 201, body)
        return result


async def _side_effects(sm: SM) -> int:
    async with sm() as s:
        return int((await s.execute(text("SELECT count(*) FROM side_effects"))).scalar_one())


async def test_same_key_same_body_replays(env) -> None:  # type: ignore[no-untyped-def]
    sm, store, _ = env
    first = await _handle(sm, store, "u1", "k1", H1, {"id": 1})
    second = await _handle(sm, store, "u1", "k1", H1, {"id": 2})
    assert first == New()
    assert second == Replay(status=201, body={"id": 1})
    assert await _side_effects(sm) == 1


async def test_same_key_different_body_422(env) -> None:  # type: ignore[no-untyped-def]
    sm, store, _ = env
    await _handle(sm, store, "u1", "k1", H1, {"id": 1})
    assert await _handle(sm, store, "u1", "k1", H2, {"id": 1}) == Mismatch()
    assert await _side_effects(sm) == 1


async def test_parallel_same_key_single_execution(env) -> None:  # type: ignore[no-untyped-def]
    sm, store, _ = env
    results = await asyncio.gather(
        *(_handle(sm, store, "u1", "k1", H1, {"id": 7}) for _ in range(20))
    )
    assert sum(isinstance(r, New) for r in results) == 1
    replays = [r for r in results if isinstance(r, Replay)]
    assert len(replays) == 19
    assert all(r == Replay(status=201, body={"id": 7}) for r in replays)
    assert await _side_effects(sm) == 1


async def test_key_scoped_per_principal(env) -> None:  # type: ignore[no-untyped-def]
    sm, store, _ = env
    a = await _handle(sm, store, "u1", "k1", H1, {"id": 1})
    b = await _handle(sm, store, "u2", "k1", H2, {"id": 2})
    assert a == New()
    assert b == New()
    assert await _side_effects(sm) == 2


async def test_rollback_of_first_lets_second_proceed(env) -> None:  # type: ignore[no-untyped-def]
    sm, store, _ = env
    s1 = sm()
    await s1.begin()
    assert await store.begin(s1, "u1", "k1", H1) == New()
    second = asyncio.create_task(_handle(sm, store, "u1", "k1", H1, {"id": 9}))
    await asyncio.sleep(0.3)
    assert not second.done()  # blocked on the first transaction's uncommitted row
    await s1.rollback()
    await s1.close()
    assert await second == New()
    assert await _side_effects(sm) == 1


async def test_in_progress_row_committed_by_contract_breaker(env) -> None:  # type: ignore[no-untyped-def]
    sm, store, _ = env
    async with sm() as s, s.begin():
        assert await store.begin(s, "u1", "k1", H1) == New()  # committed, never completed
    async with sm() as s, s.begin():
        assert await store.begin(s, "u1", "k1", H1) == InProgress()


async def test_prune_removes_old_rows(env) -> None:  # type: ignore[no-untyped-def]
    sm, store, tables = env
    await _handle(sm, store, "u1", "old", H1, {})
    await _handle(sm, store, "u1", "new", H1, {})
    async with sm() as s, s.begin():
        await s.execute(
            text(
                "UPDATE idempotency_keys SET created_at = now() - interval '25 hours' "
                "WHERE key = 'old'"
            )
        )
    async with sm() as s, s.begin():
        assert await store.prune(s, older_than=timedelta(hours=24)) == 1
    async with sm() as s:
        keys = (await s.execute(text("SELECT key FROM idempotency_keys"))).scalars().all()
    assert keys == ["new"]
