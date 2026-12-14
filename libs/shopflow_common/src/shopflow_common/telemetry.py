"""OpenTelemetry setup (OTLP/gRPC export to Jaeger). Safe to call once per process."""

from fastapi import FastAPI
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.aio_pika import AioPikaInstrumentor
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from sqlalchemy.ext.asyncio import AsyncEngine

from shopflow_common.config import BaseServiceSettings

_configured = False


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
        FastAPIInstrumentor.instrument_app(app)
        app.state._otel_instrumented = True
    if engine is not None and not getattr(engine.sync_engine, "_otel_instrumented", False):
        SQLAlchemyInstrumentor().instrument(  # type: ignore[no-untyped-call]
            engine=engine.sync_engine
        )
        engine.sync_engine._otel_instrumented = True  # type: ignore[attr-defined]
