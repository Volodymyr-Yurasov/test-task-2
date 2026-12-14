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
