"""OpenTelemetry setup (OTLP/gRPC export to Jaeger). Safe to call once per process.

Tracing policy for background loops: polling (outbox relay, saga claims, payment ops,
expiry sweeps, chaos refresh), health probes and /metrics run `untraced()`, otherwise each
idle poll becomes its own root trace (thousands per minute). Work a poll actually finds runs
under `stored_context(...)` (or a fresh root span), which never inherits the suppression.
"""

from collections.abc import Mapping

from fastapi import FastAPI
from fastapi.telemetry import TelemetryConfig
from opentelemetry import propagate, trace
from opentelemetry.context import Context
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.aio_pika import AioPikaInstrumentor
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
from opentelemetry.instrumentation.utils import suppress_instrumentation
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from sqlalchemy.ext.asyncio import AsyncEngine

from shopflow_common.config import BaseServiceSettings

_configured = False

# Server spans are not recorded for probes and scrapes (regexes searched in the full URL).
EXCLUDED_URLS = "/health/,/metrics"

# Context manager: no spans from any instrumentation (SQLAlchemy, httpx, aio-pika) inside.
untraced = suppress_instrumentation

# FastAPI's own (native) request telemetry, all of it off. FastAPI >= 0.168 switches it on by
# itself as soon as the process-wide tracer/meter/logger provider is a real SDK one, so a
# service built with telemetry disabled would still open server spans (parented on request
# headers only) whenever anything else in the process installed a provider.
NATIVE_TELEMETRY_OFF: TelemetryConfig = {
    "tracing": False,
    "metrics": False,
    "logs": False,
    "operation_spans": False,
    "auto_configure": False,
}


def fastapi_telemetry(enabled: bool) -> TelemetryConfig | None:
    """`FastAPI(telemetry=...)` for an api app whose service telemetry is `enabled` or not.

    Disabled: no native FastAPI spans, metrics or logs at all, so `TELEMETRY_ENABLED=false`
    really means no spans. Enabled: FastAPI's defaults, which stand down by themselves once
    `setup_telemetry` adds the OpenTelemetry instrumentor's middleware (FastAPI detects it in
    the built middleware stack), so the instrumentor stays the one source of server spans.
    """
    return None if enabled else NATIVE_TELEMETRY_OFF.copy()


def stored_context(headers: Mapping[str, str] | None) -> Context:
    """The trace context in stored W3C headers, built on an EMPTY context.

    Never inherits the caller's span or an `untraced()` suppression; without a traceparent
    the result starts a new root trace.
    """
    return propagate.extract(dict(headers or {}), context=Context())


def setup_telemetry(app: FastAPI | None, service_name: str, engine: AsyncEngine | None) -> None:
    global _configured
    if not _configured:
        provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
        # BatchSpanProcessor exports in a background thread: an unreachable
        # collector never blocks or crashes the service.
        provider.add_span_processor(
            BatchSpanProcessor(
                OTLPSpanExporter(endpoint=BaseServiceSettings().otlp_endpoint, insecure=True)
            )
        )
        trace.set_tracer_provider(provider)
        HTTPXClientInstrumentor().instrument()  # type: ignore[no-untyped-call]
        AioPikaInstrumentor().instrument()  # type: ignore[no-untyped-call]
        _configured = True
    if app is not None and not getattr(app.state, "_otel_instrumented", False):
        FastAPIInstrumentor.instrument_app(app, excluded_urls=EXCLUDED_URLS)
        app.state._otel_instrumented = True
    if engine is not None and not getattr(engine.sync_engine, "_otel_instrumented", False):
        SQLAlchemyInstrumentor().instrument(  # type: ignore[no-untyped-call]
            engine=engine.sync_engine
        )
        engine.sync_engine._otel_instrumented = True  # type: ignore[attr-defined]
