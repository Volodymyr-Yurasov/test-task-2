"""Payments worker: provider simulator + outbox relay (amqp + webhook) + idempotency prune.

Run with: python -m payments.worker
"""

import asyncio
import contextlib
import random
import signal
from datetime import timedelta

import structlog
from shopflow_common.auth import ServiceTokenClient
from shopflow_common.config import read_secret
from shopflow_common.db import make_engine, session_factory
from shopflow_common.health import amqp_check, db_check
from shopflow_common.idempotency import IdempotencyStore
from shopflow_common.logging import configure_logging
from shopflow_common.outbox import AmqpSink, OutboxRelay, WebhookSink
from shopflow_common.telemetry import setup_telemetry
from shopflow_common.worker_http import serve_worker_http
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments.chaos_store import ChaosStore
from payments.db.models import idempotency
from payments.processor import processor_loop
from payments.settings import Settings

log = structlog.get_logger("payments.worker")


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


async def refresh_chaos_loop(chaos: ChaosStore, interval: float) -> None:
    """Keeps ChaosStore.cached fresh for the webhook sink's synchronous duplicate-rate lookup."""
    while True:
        try:
            await chaos.get()
        except Exception:  # noqa: BLE001
            log.error("chaos_refresh_failed", exc_info=True)
        await asyncio.sleep(interval)


async def main(settings: Settings | None = None) -> None:
    settings = settings or Settings()
    configure_logging(settings.service_name)
    engine = make_engine(settings.resolved_database_url())
    if settings.telemetry_enabled:
        setup_telemetry(None, settings.service_name, engine)
    sessions = session_factory(engine)
    chaos = ChaosStore(sessions, settings.chaos_defaults(), settings.chaos_cache_ttl_seconds)
    rng = random.Random()

    token_client = ServiceTokenClient(
        settings.token_url,
        "payments",
        read_secret("client_payments_secret"),
        ["orders:callback"],
    )
    amqp_url = settings.resolved_amqp_url()
    amqp = AmqpSink(amqp_url, service=settings.service_name)
    webhook = WebhookSink(
        settings.orders_callback_url,
        settings.resolved_hmac_key(),
        token_client,
        duplicate_rate=lambda: chaos.cached.duplicate_callback_rate,
    )
    relay = OutboxRelay({"amqp": amqp, "webhook": webhook}, sessions, service=settings.service_name)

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
        asyncio.create_task(relay.run(), name="outbox-relay"),
        asyncio.create_task(
            processor_loop(
                sessions,
                chaos,
                rng,
                batch=settings.processor_batch_size,
                poll=settings.processor_poll_seconds,
            ),
            name="processor",
        ),
        asyncio.create_task(
            refresh_chaos_loop(chaos, settings.chaos_cache_ttl_seconds), name="chaos-refresh"
        ),
        asyncio.create_task(
            prune_loop(
                sessions,
                settings.idempotency_prune_interval_seconds,
                settings.idempotency_retention_hours,
            ),
            name="idempotency-prune",
        ),
    ]
    log.info("payments_worker_started")
    stopper = asyncio.create_task(stop.wait())
    await asyncio.wait([*tasks, stopper], return_when=asyncio.FIRST_COMPLETED)
    log.info("payments_worker_stopping")
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    stopper.cancel()
    with contextlib.suppress(Exception):
        await amqp.close()
        await webhook.close()
    await engine.dispose()
    log.info("payments_worker_stopped")


if __name__ == "__main__":
    asyncio.run(main())
