import time

import pytest
from fastapi import FastAPI
from opentelemetry.instrumentation.aio_pika import AioPikaInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
from shopflow_common.db import make_engine
from shopflow_common.telemetry import setup_telemetry

pytestmark = pytest.mark.unit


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
