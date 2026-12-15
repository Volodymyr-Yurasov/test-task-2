"""Payments worker: provider simulator + outbox relay (amqp + webhook) + idempotency prune.

Run with: python -m payments.worker
"""

import asyncio
import contextlib
import random
import sys
from datetime import timedelta

import structlog
from shopflow_common.auth import ServiceTokenClient
from shopflow_common.config import read_secret
from shopflow_common.db import make_engine, session_factory
from shopflow_common.health import amqp_check, db_check
from shopflow_common.idempotency import IdempotencyStore
from shopflow_common.logging import configure_logging
from shopflow_common.outbox import AmqpSink, OutboxRelay, WebhookSink
from shopflow_common.supervisor import supervise
from shopflow_common.telemetry import setup_telemetry, untraced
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
            with untraced():  # periodic housekeeping, not request work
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
            with untraced():  # polled every second
                await chaos.get()
        except Exception:  # noqa: BLE001
            log.error("chaos_refresh_failed", exc_info=True)
        await asyncio.sleep(interval)


async def main(settings: Settings | None = None) -> int:
    """Run until SIGTERM/SIGINT; returns the exit code (1 if a task died)."""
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
    # One independent lane per sink: a broker outage holding back payment.refunded events
    # never stalls the payment callbacks to orders (and a dead orders-api never stalls events).
    relay = OutboxRelay({"amqp": amqp, "webhook": webhook}, sessions, service=settings.service_name)

    log.info("payments_worker_started")
    code = await supervise(
        {
            "worker-http": serve_worker_http(
                {"db": db_check(engine), "broker": amqp_check(amqp_url)},
                settings.worker_http_port,
            ),
            "outbox-relay": relay.run(),
            "processor": processor_loop(
                sessions,
                chaos,
                rng,
                batch=settings.processor_batch_size,
                poll=settings.processor_poll_seconds,
            ),
            "chaos-refresh": refresh_chaos_loop(chaos, settings.chaos_cache_ttl_seconds),
            "idempotency-prune": prune_loop(
                sessions,
                settings.idempotency_prune_interval_seconds,
                settings.idempotency_retention_hours,
            ),
        },
        service=settings.service_name,
    )
    with contextlib.suppress(Exception):
        await amqp.close()
    with contextlib.suppress(Exception):
        await webhook.close()
    await engine.dispose()
    log.info("payments_worker_stopped", exit_code=code)
    return code


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
