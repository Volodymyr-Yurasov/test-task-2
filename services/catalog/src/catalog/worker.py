"""Catalog worker: outbox relay + reservation expiry sweeper + idempotency prune.

Run with: python -m catalog.worker
"""

import asyncio
import contextlib
import sys
from datetime import timedelta
from uuid import UUID

import structlog
from shopflow_common.db import make_engine, session_factory
from shopflow_common.health import amqp_check, db_check
from shopflow_common.idempotency import IdempotencyStore
from shopflow_common.logging import configure_logging
from shopflow_common.outbox import AmqpSink, OutboxRelay
from shopflow_common.supervisor import supervise
from shopflow_common.telemetry import setup_telemetry, untraced
from shopflow_common.worker_http import serve_worker_http
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from catalog.db.models import idempotency
from catalog.domain.reservations import expire_due
from catalog.settings import Settings

log = structlog.get_logger("catalog.worker")


async def sweep_pass(sessions: async_sessionmaker[AsyncSession], batch: int) -> int:
    """Drain all due reservations batch by batch. Returns how many were expired.

    Reservations that fail are skipped for the rest of this pass (they are retried on the next
    pass), so one poisoned row cannot starve the rows behind it.
    """
    failed: set[UUID] = set()
    total = 0
    while True:
        before = len(failed)
        n = await expire_due(sessions, batch, failed)
        total += n
        if n + (len(failed) - before) < batch:
            return total


async def sweeper_loop(
    sessions: async_sessionmaker[AsyncSession], interval: float, batch: int
) -> None:
    while True:
        try:
            await sweep_pass(sessions, batch)
        except Exception:  # noqa: BLE001 - never let one failure kill the loop
            log.error("expiry_sweep_failed", exc_info=True)
        await asyncio.sleep(interval)


async def prune_loop(
    sessions: async_sessionmaker[AsyncSession], interval: float, retention_hours: int
) -> None:
    store = IdempotencyStore(idempotency)
    while True:
        try:
            with untraced():  # periodic housekeeping, not request work
                async with sessions() as session, session.begin():
                    n = await store.prune(session, timedelta(hours=retention_hours))
            log.info("idempotency_pruned", rows=n)
        except Exception:  # noqa: BLE001
            log.error("idempotency_prune_failed", exc_info=True)
        await asyncio.sleep(interval)


async def main(settings: Settings | None = None) -> int:
    """Run until SIGTERM/SIGINT; returns the exit code (1 if a task died)."""
    settings = settings or Settings()
    configure_logging(settings.service_name)
    engine = make_engine(settings.resolved_database_url())
    if settings.telemetry_enabled:
        setup_telemetry(None, settings.service_name, engine)
    sessions = session_factory(engine)
    sink = AmqpSink(settings.resolved_amqp_url(), service=settings.service_name)
    relay = OutboxRelay({"amqp": sink}, sessions, service=settings.service_name)

    log.info("catalog_worker_started")
    code = await supervise(
        {
            "worker-http": serve_worker_http(
                {"db": db_check(engine), "broker": amqp_check(settings.resolved_amqp_url())},
                settings.worker_http_port,
            ),
            "outbox-relay": relay.run(),
            "expiry-sweeper": sweeper_loop(
                sessions, settings.sweep_interval_seconds, settings.sweep_batch_size
            ),
            "idempotency-prune": prune_loop(
                sessions,
                settings.idempotency_prune_interval_seconds,
                settings.idempotency_retention_hours,
            ),
        },
        service=settings.service_name,
    )
    with contextlib.suppress(Exception):
        await sink.close()
    await engine.dispose()
    log.info("catalog_worker_stopped", exit_code=code)
    return code


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
