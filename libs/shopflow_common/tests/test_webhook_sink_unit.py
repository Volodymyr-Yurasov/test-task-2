import json
import uuid
from datetime import UTC, datetime

import httpx
import pytest
from shopflow_common.auth import ServiceTokenClient
from shopflow_common.http import hmac
from shopflow_common.outbox import OutboxRow, PermanentDeliveryError, WebhookSink

pytestmark = pytest.mark.unit

KEY = b"k" * 32


def token_client() -> ServiceTokenClient:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"access_token": "tok-1", "expires_in": 900})

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return ServiceTokenClient(
        "http://id/oauth/token", "payments", "s", ["orders:callback"], http_client=http
    )


def row() -> OutboxRow:
    return OutboxRow(
        id=1,
        message_id=uuid.uuid4(),
        aggregate_id=uuid.uuid4(),
        aggregate_seq=1,
        routing_key="payment.callback.v1",
        body={"type": "payment.callback", "payload": {"amount_cents": 5}},
        headers={"traceparent": "00-" + "a" * 32 + "-" + "b" * 16 + "-01"},
        sink="webhook",
        created_at=datetime.now(UTC),
    )


def make(
    status: int | Exception = 200, rate: float = 0.0
) -> tuple[WebhookSink, list[httpx.Request]]:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if isinstance(status, Exception):
            raise status
        return httpx.Response(status)

    sink = WebhookSink(
        "http://orders/internal/payments/callback",
        KEY,
        token_client(),
        duplicate_rate=lambda: rate,
        transport=httpx.MockTransport(handler),
    )
    return sink, seen


async def test_signed_request_verifies_and_carries_headers() -> None:
    sink, seen = make()
    r = row()
    await sink.send(r)
    (req,) = seen
    assert json.loads(req.content) == r.body
    assert hmac.verify_headers(req.content, dict(req.headers), KEY)
    assert req.headers["authorization"] == "Bearer tok-1"
    assert req.headers["traceparent"] == r.headers["traceparent"]
    assert req.headers["content-type"].startswith("application/json")


@pytest.mark.parametrize("code", [400, 403, 404, 422])
async def test_4xx_is_permanent(code: int) -> None:
    sink, seen = make(code)
    with pytest.raises(PermanentDeliveryError):
        await sink.send(row())


@pytest.mark.parametrize("code", [401, 429, 500, 502, 503])
async def test_429_and_5xx_are_transient(code: int) -> None:
    sink, _ = make(code)
    with pytest.raises(Exception) as exc:
        await sink.send(row())
    assert not isinstance(exc.value, PermanentDeliveryError)


async def test_connection_error_is_transient() -> None:
    sink, _ = make(httpx.ConnectError("boom"))
    with pytest.raises(httpx.ConnectError):
        await sink.send(row())


async def test_duplicate_rate_sends_identical_request_twice() -> None:
    sink, seen = make(rate=1.0)
    await sink.send(row())
    assert len(seen) == 2
    assert seen[0].content == seen[1].content
    assert seen[0].headers["x-signature"] == seen[1].headers["x-signature"]


async def test_no_duplicate_when_rate_zero_or_failure() -> None:
    sink, seen = make(rate=0.0)
    await sink.send(row())
    assert len(seen) == 1
    sink, seen = make(500, rate=1.0)
    with pytest.raises(Exception):  # noqa: B017
        await sink.send(row())
    assert len(seen) == 1


async def test_relayed_webhook_post_is_a_child_of_the_stored_trace() -> None:
    """Real httpx instrumentation: the POST's traceparent continues the stored trace."""
    from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
    from shopflow_common.outbox.relay import deliver

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    sink, seen = make()
    HTTPXClientInstrumentor.instrument_client(sink._http, tracer_provider=provider)
    r = row()
    stored_trace, stored_span = r.headers["traceparent"].split("-")[1:3]

    await deliver(sink, r)

    _, trace_id, span_id, _ = seen[0].headers["traceparent"].split("-")
    assert trace_id == stored_trace
    assert span_id != stored_span  # a new client span, not the stored header passed through
    (client_span,) = exporter.get_finished_spans()
    assert format(client_span.context.span_id, "016x") == span_id
    assert client_span.parent is not None
    assert format(client_span.parent.span_id, "016x") == stored_span
