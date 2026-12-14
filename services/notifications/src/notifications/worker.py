"""Notifications worker: a single EventConsumer on notifications.events.

Run with: python -m notifications.worker
"""

import asyncio
import contextlib
import signal

import structlog
from shopflow_common.db import make_engine, session_factory
from shopflow_common.logging import configure_logging
from shopflow_common.messaging.consumer import EventConsumer
from shopflow_common.telemetry import setup_telemetry

from notifications.handlers import handlers
from notifications.settings import Settings

log = structlog.get_logger("notifications.worker")


async def main(settings: Settings | None = None) -> None:
    settings = settings or Settings()
    configure_logging(settings.service_name)
    engine = make_engine(settings.resolved_database_url())
    if settings.telemetry_enabled:
        setup_telemetry(None, settings.service_name, engine)
    consumer = EventConsumer(
        settings.service_name,
        session_factory(engine),
        handlers(),
        amqp_url=settings.resolved_amqp_url(),
    )
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    task = asyncio.create_task(consumer.run(), name="consumer")
    log.info("notifications_worker_started")
    stopper = asyncio.create_task(stop.wait())
    await asyncio.wait([task, stopper], return_when=asyncio.FIRST_COMPLETED)
    if task.done() and not task.cancelled() and task.exception() is not None:
        log.error("notifications_worker_task_died", exc_info=task.exception())
    log.info("notifications_worker_stopping")
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    stopper.cancel()
    with contextlib.suppress(Exception):
        await engine.dispose()
    log.info("notifications_worker_stopped")


if __name__ == "__main__":
    asyncio.run(main())
