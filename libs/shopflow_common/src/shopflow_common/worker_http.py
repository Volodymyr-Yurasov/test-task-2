"""HTTP side channel for worker processes: /health/live, /health/ready and /metrics.

Workers (outbox relay, consumers, saga runner, sweepers) have no public API, but they own
most of the interesting metrics (outbox backlog, saga results, DLQ depth) and need a
readiness probe like any API process. This serves both on a separate port from inside the
worker's own event loop, so the metrics are the worker process's registry.
"""

import contextlib
from collections.abc import Generator

import uvicorn
from fastapi import FastAPI

from shopflow_common.health import Check, health_router
from shopflow_common.metrics import metrics_router
from shopflow_common.telemetry import NATIVE_TELEMETRY_OFF


def worker_app(checks: dict[str, Check]) -> FastAPI:
    # Probes and scrapes only: FastAPI's native OpenTelemetry spans would turn every one
    # into a root trace (api apps use the instrumentor with excluded URLs instead).
    app = FastAPI(
        title="worker",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        telemetry=NATIVE_TELEMETRY_OFF.copy(),
    )
    app.include_router(health_router(checks))
    app.include_router(metrics_router())
    return app


class _WorkerServer(uvicorn.Server):
    """uvicorn without its signal handling: the worker owns SIGTERM/SIGINT and its shutdown."""

    @contextlib.contextmanager
    def capture_signals(self) -> Generator[None]:
        yield


def worker_server(checks: dict[str, Check], port: int, host: str = "0.0.0.0") -> uvicorn.Server:
    config = uvicorn.Config(
        worker_app(checks),
        host=host,
        port=port,
        lifespan="off",
        access_log=False,
        log_config=None,  # keep the service's structlog configuration
    )
    return _WorkerServer(config)


async def serve_worker_http(checks: dict[str, Check], port: int, host: str = "0.0.0.0") -> None:
    """Serve until cancelled (run it as one of the worker's tasks).

    uvicorn reports a startup failure (e.g. the port is taken) with sys.exit(), which would
    escape asyncio.run() past the worker's supervision and cleanup; it is turned into an
    ordinary exception so the supervisor sees a dead task and the worker exits non-zero.
    """
    try:
        await worker_server(checks, port, host).serve()
    except SystemExit as exc:
        raise RuntimeError(f"worker http failed to start on {host}:{port}") from exc
