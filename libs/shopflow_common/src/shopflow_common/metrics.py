"""Prometheus metrics shared across services."""

from fastapi import APIRouter, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

SAGA_TOTAL = Counter("saga_total", "Completed sagas by result", ["result"])
SAGA_STEP_SECONDS = Histogram("saga_step_duration_seconds", "Saga step duration", ["step"])
SAGA_COMPENSATION_SKIPPED = Counter(
    "saga_compensation_skipped_total",
    "Compensation steps skipped after a permanent refusal (e.g. a REFUND that could not run)",
    ["step"],
)
OUTBOX_BACKLOG = Gauge("outbox_backlog", "Unpublished outbox rows", ["service"])
OUTBOX_UNROUTABLE = Counter(
    "outbox_unroutable_total",
    "Published events returned by the broker as unroutable",
    ["service", "routing_key"],
)
DLQ_MESSAGES = Gauge("dlq_messages", "Messages sitting in a DLQ", ["queue"])


def metrics_router() -> APIRouter:
    router = APIRouter()

    @router.get("/metrics", include_in_schema=False)
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return router
