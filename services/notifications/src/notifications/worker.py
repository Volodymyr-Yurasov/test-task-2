"""Notifications worker: a single EventConsumer on notifications.events.

Run with: python -m notifications.worker
"""

import asyncio
import contextlib
import sys

import structlog
from shopflow_common.db import make_engine, session_factory
from shopflow_common.health import amqp_check, db_check
from shopflow_common.logging import configure_logging
from shopflow_common.messaging.consumer import EventConsumer
from shopflow_common.supervisor import supervise
from shopflow_common.telemetry import setup_telemetry
from shopflow_common.worker_http import serve_worker_http

from notifications.handlers import handlers
from notifications.settings import Settings

log = structlog.get_logger("notifications.worker")


async def main(settings: Settings | None = None) -> int:
    """Run until SIGTERM/SIGINT; returns the exit code (1 if a task died)."""
    settings = settings or Settings()
    configure_logging(settings.service_name)
    engine = make_engine(settings.resolved_database_url())
    if settings.telemetry_enabled:
        setup_telemetry(None, settings.service_name, engine)
    amqp_url = settings.resolved_amqp_url()
    consumer = EventConsumer(
        settings.service_name,
        session_factory(engine),
        handlers(),
        amqp_url=amqp_url,
    )
    log.info("notifications_worker_started")
    code = await supervise(
        {
            "worker-http": serve_worker_http(
                {"db": db_check(engine), "broker": amqp_check(amqp_url)},
                settings.worker_http_port,
            ),
            "consumer": consumer.run(),
        },
        service=settings.service_name,
    )
    with contextlib.suppress(Exception):
        await engine.dispose()
    log.info("notifications_worker_stopped", exit_code=code)
    return code


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
