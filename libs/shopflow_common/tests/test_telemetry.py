import time

import pytest
from fastapi import FastAPI
from fastapi.telemetry import TelemetryConfig
from fastapi.testclient import TestClient
from opentelemetry import trace
from opentelemetry.instrumentation.aio_pika import AioPikaInstrumentor
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from shopflow_common.db import make_engine
from shopflow_common.telemetry import EXCLUDED_URLS, fastapi_telemetry, setup_telemetry
from shopflow_common.worker_http import worker_app

pytestmark = pytest.mark.unit


@pytest.fixture
def global_sdk_provider(monkeypatch: pytest.MonkeyPatch) -> InMemorySpanExporter:
    """A process-wide SDK tracer provider, as any earlier `setup_telemetry` leaves behind.

    The getter is patched (and restored) instead of calling `set_tracer_provider`, which
    can be done only once per process and would leak into every later test.
    """
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(trace, "get_tracer_provider", lambda: provider)
    return exporter


def _pinged(app: FastAPI) -> None:
    @app.get("/ping")
    async def ping() -> dict[str, str]:
        return {"ok": "yes"}

    with TestClient(app) as client:
        assert client.get("/ping").status_code == 200


def _server_spans(exporter: InMemorySpanExporter) -> list[ReadableSpan]:
    return [s for s in exporter.get_finished_spans() if s.kind == trace.SpanKind.SERVER]


def test_fastapi_native_telemetry_follows_a_global_sdk_provider(
    global_sdk_provider: InMemorySpanExporter,
) -> None:
    # The hazard the guard exists for: FastAPI's defaults trace with no setup at all.
    _pinged(FastAPI())
    (span,) = _server_spans(global_sdk_provider)
    assert span.instrumentation_scope is not None
    assert span.instrumentation_scope.name == "fastapi"


def test_disabled_service_telemetry_means_no_fastapi_spans(
    global_sdk_provider: InMemorySpanExporter,
) -> None:
    _pinged(FastAPI(telemetry=fastapi_telemetry(False)))
    assert global_sdk_provider.get_finished_spans() == ()


def test_disabled_config_is_a_fresh_copy_every_call() -> None:
    first = fastapi_telemetry(False)
    assert first is not None and first is not fastapi_telemetry(False)
    first["tracing"] = True
    second: TelemetryConfig | None = fastapi_telemetry(False)
    assert second is not None and second["tracing"] is False


def test_enabled_service_telemetry_leaves_server_spans_to_the_instrumentor(
    global_sdk_provider: InMemorySpanExporter,
) -> None:
    # What setup_telemetry does to an api app in production: FastAPI sees the
    # instrumentor's middleware in the built stack and records nothing of its own.
    assert fastapi_telemetry(True) is None
    app = FastAPI(telemetry=fastapi_telemetry(True))
    FastAPIInstrumentor.instrument_app(app, excluded_urls=EXCLUDED_URLS)
    _pinged(app)
    (span,) = _server_spans(global_sdk_provider)
    assert span.instrumentation_scope is not None
    assert span.instrumentation_scope.name == "opentelemetry.instrumentation.fastapi"
    assert all(
        s.instrumentation_scope is None or s.instrumentation_scope.name != "fastapi"
        for s in global_sdk_provider.get_finished_spans()
    )


def test_worker_probe_app_records_no_spans(global_sdk_provider: InMemorySpanExporter) -> None:
    with TestClient(worker_app({})) as client:
        assert client.get("/health/live").status_code == 200
        assert client.get("/metrics").status_code == 200
    assert global_sdk_provider.get_finished_spans() == ()


def test_setup_telemetry_twice_with_unreachable_collector(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OTLP_ENDPOINT", "http://127.0.0.1:1")
    app = FastAPI()
    engine = make_engine("postgresql+asyncpg://u:p@127.0.0.1:1/db")
    start = time.monotonic()
    setup_telemetry(app, "svc-test", engine)
    setup_telemetry(app, "svc-test", engine)
    setup_telemetry(None, "svc-test", None)
    assert time.monotonic() - start < 2
    assert getattr(app, "_is_instrumented_by_opentelemetry", False)
    assert HTTPXClientInstrumentor().is_instrumented_by_opentelemetry  # type: ignore[no-untyped-call]
    # aio-pika instrumentor supports aio-pika <11; locked version is 10.x
    assert AioPikaInstrumentor().is_instrumented_by_opentelemetry  # type: ignore[no-untyped-call]
    assert SQLAlchemyInstrumentor().is_instrumented_by_opentelemetry  # type: ignore[no-untyped-call]


def test_stored_context_escapes_untraced_and_the_callers_span() -> None:
    from opentelemetry import context as otel_context
    from opentelemetry import trace
    from opentelemetry.instrumentation.utils import is_instrumentation_enabled
    from shopflow_common.telemetry import stored_context, untraced

    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    with untraced():
        assert not is_instrumentation_enabled()
        token = otel_context.attach(
            stored_context({"traceparent": f"00-{trace_id}-00f067aa0ba902b7-01"})
        )
        try:
            assert is_instrumentation_enabled()  # real work found by a poll is traced
            span = trace.get_current_span().get_span_context()
            assert format(span.trace_id, "032x") == trace_id
        finally:
            otel_context.detach(token)
        assert not trace.get_current_span(stored_context(None)).get_span_context().is_valid
