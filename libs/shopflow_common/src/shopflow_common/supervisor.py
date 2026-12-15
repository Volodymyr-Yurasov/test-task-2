"""Worker process supervision: run the worker's tasks until a stop signal or until one dies."""

import asyncio
import contextlib
import signal
from collections.abc import Coroutine, Mapping
from typing import Any

import structlog

log = structlog.get_logger("shopflow_common.supervisor")


async def supervise(
    coros: Mapping[str, Coroutine[Any, Any, Any]],
    *,
    service: str,
    stop: asyncio.Event | None = None,
) -> int:
    """Run each coroutine as a named task until `stop` is set (SIGTERM/SIGINT) or one ends.

    Every worker loop is meant to run forever, so a task that raises OR returns has died.
    All tasks are then cancelled and awaited. Returns the process exit code: 0 after a
    requested stop, 1 when a task died, so the restart policy, `docker ps` and the exit
    status all show the failure instead of a clean-looking exit 0.
    """
    stop = stop or asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):  # no signal handlers on Windows loops
            loop.add_signal_handler(sig, stop.set)
    tasks = [asyncio.create_task(coro, name=name) for name, coro in coros.items()]
    stopper = asyncio.create_task(stop.wait(), name="stop")
    await asyncio.wait([*tasks, stopper], return_when=asyncio.FIRST_COMPLETED)
    died = [t for t in tasks if t.done()]
    for t in died:
        exc = None if t.cancelled() else t.exception()
        log.error("worker_task_died", service=service, task=t.get_name(), exc_info=exc)
    log.info("worker_stopping", service=service, reason="task_died" if died else "signal")
    stopper.cancel()
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, stopper, return_exceptions=True)
    return 1 if died else 0
