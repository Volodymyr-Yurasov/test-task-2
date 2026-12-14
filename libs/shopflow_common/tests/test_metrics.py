import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from shopflow_common import metrics

pytestmark = pytest.mark.unit


def test_metrics_endpoint_exposes_exact_names_and_labels() -> None:
    metrics.SAGA_TOTAL.labels(result="confirmed").inc()
    metrics.SAGA_STEP_SECONDS.labels(step="payment").observe(0.1)
    metrics.OUTBOX_BACKLOG.labels(service="orders").set(3)
    metrics.DLQ_MESSAGES.labels(queue="orders.dlq").set(1)
    metrics.OUTBOX_UNROUTABLE.labels(service="orders", routing_key="order.created.v1").inc()
    app = FastAPI()
    app.include_router(metrics.metrics_router())
    r = TestClient(app).get("/metrics")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/plain")
    body = r.text
    assert 'saga_total{result="confirmed"}' in body
    assert 'saga_step_duration_seconds_bucket{le="0.005",step="payment"}' in body
    assert 'outbox_backlog{service="orders"} 3.0' in body
    assert 'dlq_messages{queue="orders.dlq"} 1.0' in body
    assert 'outbox_unroutable_total{routing_key="order.created.v1",service="orders"} 1.0' in body
    assert metrics.OUTBOX_UNROUTABLE._labelnames == ("service", "routing_key")
    for m, label in [
        (metrics.SAGA_TOTAL, "result"),
        (metrics.SAGA_STEP_SECONDS, "step"),
        (metrics.OUTBOX_BACKLOG, "service"),
        (metrics.DLQ_MESSAGES, "queue"),
    ]:
        assert m._labelnames == (label,)
