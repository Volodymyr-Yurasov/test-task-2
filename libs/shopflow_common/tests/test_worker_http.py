import asyncio
import signal
import socket

import httpx
import pytest
from fastapi.testclient import TestClient
from shopflow_common import metrics
from shopflow_common.worker_http import serve_worker_http, worker_app, worker_server

pytestmark = pytest.mark.unit


async def ok() -> None:
    return None


async def broken() -> None:
    raise ConnectionError("broker down")


def test_worker_app_serves_metrics_and_health() -> None:
    metrics.OUTBOX_BACKLOG.labels(service="worker-test").set(7)
    client = TestClient(worker_app({"db": ok, "broker": broken}))
    assert client.get("/health/live").json() == {"status": "ok"}
    ready = client.get("/health/ready")
    assert ready.status_code == 503
    assert ready.json()["failed"] == ["broker"]
    body = client.get("/metrics").text
    assert 'outbox_backlog{service="worker-test"} 7.0' in body


def test_worker_probes_and_scrapes_emit_no_spans(monkeypatch: pytest.MonkeyPatch) -> None:
    from fastapi import FastAPI
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(trace, "get_tracer_provider", lambda: provider)

    # Control: a plain FastAPI app traces natively under this provider...
    control = FastAPI()
    control.get("/health/live")(lambda: {"status": "ok"})
    TestClient(control).get("/health/live")
    assert exporter.get_finished_spans(), "FastAPI native tracing did not pick up the provider"
    exporter.clear()

    # ...the worker app (probes + /metrics only) must not, or every probe is a root trace.
    client = TestClient(worker_app({"db": ok}))
    client.get("/health/live")
    client.get("/health/ready")
    client.get("/metrics")
    assert exporter.get_finished_spans() == ()


async def test_worker_server_serves_over_http_and_keeps_signal_handlers() -> None:
    before = signal.getsignal(signal.SIGINT)
    server = worker_server({"db": ok}, port=0, host="127.0.0.1")
    task = asyncio.create_task(server.serve())
    try:
        async with asyncio.timeout(5):
            while not server.started:  # noqa: ASYNC110 - uvicorn exposes only a flag
                await asyncio.sleep(0.01)
        # The worker owns SIGTERM/SIGINT: uvicorn must not replace the handlers.
        assert signal.getsignal(signal.SIGINT) is before
        port = server.servers[0].sockets[0].getsockname()[1]
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as http:
            assert (await http.get("/health/ready")).status_code == 200
            assert (await http.get("/metrics")).status_code == 200
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, 5)


async def test_port_in_use_is_a_task_failure_not_a_process_exit() -> None:
    # Hold the port with a listening socket so uvicorn's bind fails (it then calls sys.exit).
    taken = socket.socket()
    taken.bind(("127.0.0.1", 0))
    taken.listen()
    port = taken.getsockname()[1]
    try:
        with pytest.raises(RuntimeError, match="worker http failed to start"):
            await asyncio.wait_for(serve_worker_http({"db": ok}, port, host="127.0.0.1"), 5)
    finally:
        taken.close()
