"""Orders worker: saga runner + outbox relay + reservation.expired consumer + idempotency prune.

Run with: python -m orders.worker
"""

import asyncio
import contextlib
import signal
import socket
from datetime import timedelta

import structlog
from shopflow_common.auth import ServiceTokenClient
from shopflow_common.db import make_engine, session_factory
from shopflow_common.health import amqp_check, db_check
from shopflow_common.http.client import make_client
from shopflow_common.idempotency import IdempotencyStore
from shopflow_common.logging import configure_logging
from shopflow_common.messaging.consumer import EventConsumer
from shopflow_common.outbox import AmqpSink, OutboxRelay
from shopflow_common.telemetry import setup_telemetry
from shopflow_common.worker_http import serve_worker_http
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from orders.consumer import handlers
from orders.db.models import idempotency
from orders.runner import SagaRunner
from orders.settings import Settings
from orders.steps import StepExecutor

log = structlog.get_logger("orders.worker")


async def prune_loop(
    sessions: async_sessionmaker[AsyncSession], interval: float, retention_hours: int
) -> None:
    store = IdempotencyStore(idempotency)
    while True:
        try:
            async with sessions() as session, session.begin():
                n = await store.prune(session, timedelta(hours=retention_hours))
            log.info("idempotency_pruned", rows=n)
        except Exception:  # noqa: BLE001
            log.error("idempotency_prune_failed", exc_info=True)
        await asyncio.sleep(interval)


async def main(settings: Settings | None = None) -> None:
    settings = settings or Settings()
    configure_logging(settings.service_name)
    engine = make_engine(settings.resolved_database_url())
    if settings.telemetry_enabled:
        setup_telemetry(None, settings.service_name, engine)
    sessions = session_factory(engine)

    tokens = ServiceTokenClient(
        settings.token_url,
        "orders",
        settings.resolved_client_secret(),
        ["catalog:reserve", "payments:write"],
    )
    catalog = make_client(settings.catalog_url, tokens, timeout=settings.http_timeout_seconds)
    payments = make_client(settings.payments_url, tokens, timeout=settings.http_timeout_seconds)
    runner = SagaRunner(
        sessions,
        StepExecutor(catalog, payments),
        owner=f"{socket.gethostname()}-{id(sessions):x}",
        batch=settings.runner_batch_size,
        lease_seconds=settings.runner_lease_seconds,
        poll=settings.runner_poll_seconds,
    )
    amqp_url = settings.resolved_amqp_url()
    amqp = AmqpSink(amqp_url, service=settings.service_name)
    relay = OutboxRelay({"amqp": amqp}, sessions, service=settings.service_name)
    consumer = EventConsumer(settings.service_name, sessions, handlers(), amqp_url=amqp_url)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    tasks = [
        asyncio.create_task(
            serve_worker_http(
                {"db": db_check(engine), "broker": amqp_check(amqp_url)},
                settings.worker_http_port,
            ),
            name="worker-http",
        ),
        asyncio.create_task(runner.run(), name="saga-runner"),
        asyncio.create_task(relay.run(), name="outbox-relay"),
        asyncio.create_task(consumer.run(), name="consumer"),
        asyncio.create_task(
            prune_loop(
                sessions,
                settings.idempotency_prune_interval_seconds,
                settings.idempotency_retention_hours,
            ),
            name="idempotency-prune",
        ),
    ]
    log.info("orders_worker_started", runner=runner.owner)
    stopper = asyncio.create_task(stop.wait())
    await asyncio.wait([*tasks, stopper], return_when=asyncio.FIRST_COMPLETED)
    for t in tasks:
        if t.done() and not t.cancelled() and t.exception() is not None:
            log.error("orders_worker_task_died", task=t.get_name(), exc_info=t.exception())
    log.info("orders_worker_stopping")
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    stopper.cancel()
    with contextlib.suppress(Exception):
        await amqp.close()
    await catalog.aclose()
    await payments.aclose()
    await engine.dispose()
    log.info("orders_worker_stopped")


if __name__ == "__main__":
    asyncio.run(main())
