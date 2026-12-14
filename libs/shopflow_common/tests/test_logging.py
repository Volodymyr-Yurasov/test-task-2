import json

import pytest
from opentelemetry.sdk.trace import TracerProvider
from shopflow_common.logging import configure_logging

pytestmark = pytest.mark.unit


def test_log_contains_trace_id(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("svc-test")
    import structlog

    tracer = TracerProvider().get_tracer("t")
    with tracer.start_as_current_span("s") as span:
        structlog.get_logger().info("hello", foo="bar")
        ctx = span.get_span_context()
    line = capsys.readouterr().out.strip().splitlines()[-1]
    data = json.loads(line)
    assert data["trace_id"] == format(ctx.trace_id, "032x")
    assert data["span_id"] == format(ctx.span_id, "016x")
    assert data["service"] == "svc-test"
    assert data["event"] == "hello"
    assert data["level"] == "info"
    assert "timestamp" in data


def test_stdlib_logging_is_json(capsys: pytest.CaptureFixture[str]) -> None:
    import logging

    configure_logging("svc-test")
    logging.getLogger("uvicorn.error").warning("boom")
    data = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert data["event"] == "boom"
    assert data["level"] == "warning"
    assert data["service"] == "svc-test"
