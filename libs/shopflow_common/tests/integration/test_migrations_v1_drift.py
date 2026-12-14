"""The frozen v1 DDL must match the library's live table definitions."""

from collections.abc import Callable
from typing import Any

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from shopflow_common.idempotency import idempotency_tables
from shopflow_common.messaging.inbox import inbox_tables
from shopflow_common.migrations import v1
from shopflow_common.outbox import outbox_tables

pytestmark = pytest.mark.integration


def _describe(bind: sa.Connection, names: list[str]) -> dict[str, Any]:
    insp = sa.inspect(bind)
    out: dict[str, Any] = {}
    for name in names:
        out[name] = {
            "columns": {
                c["name"]: (
                    c["type"].compile(dialect=bind.dialect),
                    c["nullable"],
                    _norm_default(c.get("default")),
                )
                for c in insp.get_columns(name)
            },
            "pk": sorted(insp.get_pk_constraint(name)["constrained_columns"]),
            "unique": sorted(tuple(u["column_names"]) for u in insp.get_unique_constraints(name)),
            "indexes": sorted(
                (
                    i["name"],
                    tuple(i["column_names"]),
                    bool(i.get("unique")),
                    str(i.get("dialect_options", {}).get("postgresql_where")),
                )
                for i in insp.get_indexes(name)
                # a UNIQUE constraint is reported as both; compare it via "unique" only
                if i["name"] not in {u["name"] for u in insp.get_unique_constraints(name)}
            ),
            "checks": sorted(
                (c["name"], c["sqltext"].replace(" ", "")) for c in insp.get_check_constraints(name)
            ),
        }
    return out


def _norm_default(value: Any) -> str | None:
    return None if value is None else str(value).replace("::text", "")


async def _describe_async(
    pg_url: str, schema: str, build: Callable[[sa.Connection], None]
) -> dict[str, Any]:
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(pg_url)
    try:
        async with engine.begin() as conn:
            await conn.execute(sa.text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
            await conn.execute(sa.text(f"CREATE SCHEMA {schema}"))
            await conn.execute(sa.text(f"SET LOCAL search_path TO {schema}"))

            def work(c: sa.Connection) -> dict[str, Any]:
                build(c)
                return _describe(c, sorted(sa.inspect(c).get_table_names(schema=schema)))

            return await conn.run_sync(work)
    finally:
        await engine.dispose()


def _frozen(c: sa.Connection) -> None:
    op = Operations(MigrationContext.configure(c))
    v1.create_outbox_v1(op)
    v1.create_inbox_v1(op)
    v1.create_idempotency_v1(op)


def _live(c: sa.Connection) -> None:
    md = sa.MetaData()
    outbox_tables(md)
    inbox_tables(md)
    idempotency_tables(md)
    md.create_all(c)


async def test_v1_helpers_match_library_models(pg_url: str) -> None:
    frozen = await _describe_async(pg_url, "drift_frozen", _frozen)
    live = await _describe_async(pg_url, "drift_live", _live)
    assert (
        set(frozen)
        == set(live)
        == {
            "outbox",
            "outbox_aggregate_seq",
            "inbox",
            "consumer_position",
            "idempotency_keys",
        }
    )
    for table in live:
        assert frozen[table] == live[table], f"drift in {table}"


async def test_drift_check_detects_a_difference(pg_url: str) -> None:
    def drifted(c: sa.Connection) -> None:
        _frozen(c)
        c.execute(sa.text("ALTER TABLE outbox ALTER COLUMN routing_key DROP NOT NULL"))

    frozen = await _describe_async(pg_url, "drift_frozen2", drifted)
    live = await _describe_async(pg_url, "drift_live2", _live)
    assert frozen["outbox"] != live["outbox"]
