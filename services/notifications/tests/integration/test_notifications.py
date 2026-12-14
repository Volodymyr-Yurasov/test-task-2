import json
import uuid
from typing import Any

import pytest
import structlog
from notifications.handlers import UnknownOrderOwner, handlers
from opentelemetry import propagate, trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind
from shopflow_common.events import registry
from shopflow_common.events.envelope import EventEnvelope
from shopflow_common.messaging.consumer import EventConsumer, HandlerError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

pytestmark = pytest.mark.integration

SM = async_sessionmaker[AsyncSession]
RAW: dict[str, bytes] = {}  # message_id -> wire body (a parsed envelope is not re-serializable)


class FakeMessage:
    """Just enough of AbstractIncomingMessage for the success path of EventConsumer.handle."""

    def __init__(self, body: bytes, message_id: str, headers: dict[str, Any] | None = None) -> None:
        self.body = body
        self.message_id = message_id
        self.headers = headers or {}
        self.content_type = "application/json"
        self.acked = 0

    async def ack(self) -> None:
        self.acked += 1


def event(
    etype: str,
    payload: dict[str, Any],
    *,
    order_id: uuid.UUID,
    seq: int = 1,
    producer: str = "orders",
    message_id: uuid.UUID | None = None,
) -> EventEnvelope[Any]:
    mid = str(message_id or uuid.uuid4())
    raw = json.dumps(
        {
            "message_id": mid,
            "type": etype,
            "version": 1,
            "aggregate_id": str(order_id),
            "aggregate_seq": seq,
            "producer": producer,
            "payload": payload,
        }
    ).encode()
    RAW[mid] = raw
    return registry.parse_envelope(raw)


def confirmed(order_id: uuid.UUID, user_id: uuid.UUID, **kw: Any) -> EventEnvelope[Any]:
    return event(
        "order.confirmed",
        {
            "order_id": str(order_id),
            "user_id": str(user_id),
            "total_cents": 4200,
            "reservation_id": str(uuid.uuid4()),
            "payment_id": str(uuid.uuid4()),
        },
        order_id=order_id,
        **kw,
    )


def consumer(sessions: SM) -> EventConsumer:
    return EventConsumer(
        "notifications", sessions, handlers(), amqp_url="amqp://unused@localhost:1/"
    )


async def deliver(
    c: EventConsumer, env: EventEnvelope[Any], headers: dict[str, Any] | None = None
) -> FakeMessage:
    msg = FakeMessage(RAW[str(env.message_id)], str(env.message_id), headers)
    await c.handle(msg)  # type: ignore[arg-type]
    return msg


async def rows(sessions: SM, sql: str, **params: Any) -> list[Any]:
    async with sessions() as s:
        return list((await s.execute(text(sql), params)).all())


async def run_handler(sessions: SM, env: EventEnvelope[Any]) -> None:
    async with sessions() as s, s.begin():
        await handlers()[f"{env.type}.v{env.version}"](s, env)


async def test_duplicate_event_single_notification(sessions: SM) -> None:
    order_id, user_id = uuid.uuid4(), uuid.uuid4()
    env = confirmed(order_id, user_id)
    c = consumer(sessions)
    with structlog.testing.capture_logs() as logs:
        m1 = await deliver(c, env)
        m2 = await deliver(c, env)
    assert m1.acked == m2.acked == 1
    assert len(await rows(sessions, "SELECT 1 FROM notifications")) == 1
    sent = [e for e in logs if e["event"] == "notification_sent"]
    assert len(sent) == 1
    assert sent[0]["user_id"] == str(user_id) and sent[0]["template"] == "order_confirmed"
    assert sent[0]["order_id"] == str(order_id)


async def test_duplicate_past_the_inbox_is_deduped_by_message_id(sessions: SM) -> None:
    env = confirmed(uuid.uuid4(), uuid.uuid4())
    with structlog.testing.capture_logs() as logs:
        await run_handler(sessions, env)
        await run_handler(sessions, env)
    assert len(await rows(sessions, "SELECT 1 FROM notifications")) == 1
    assert [e["event"] for e in logs].count("notification_sent") == 1


async def test_trace_continues_from_message_headers(sessions: SM) -> None:
    provider = trace.get_tracer_provider()
    if not isinstance(provider, TracerProvider):
        provider = TracerProvider()
        trace.set_tracer_provider(provider)
        provider = trace.get_tracer_provider()
    assert isinstance(provider, TracerProvider)
    exporter = InMemorySpanExporter()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    with provider.get_tracer("producer").start_as_current_span("produce") as span:
        producer_ctx = span.get_span_context()
        carrier: dict[str, str] = {}
        propagate.inject(carrier)
    env = confirmed(uuid.uuid4(), uuid.uuid4())
    with structlog.testing.capture_logs() as logs:
        await deliver(consumer(sessions), env, carrier)
    spans = [
        s
        for s in exporter.get_finished_spans()
        if s.attributes and s.attributes.get("messaging.message.id") == str(env.message_id)
    ]
    assert len(spans) == 1
    assert spans[0].kind is SpanKind.CONSUMER
    assert spans[0].context is not None
    assert spans[0].context.trace_id == producer_ctx.trace_id
    sent = next(e for e in logs if e["event"] == "notification_sent")
    assert sent["trace_id"] == format(producer_ctx.trace_id, "032x")


async def test_order_confirmed_rendering(sessions: SM) -> None:
    oid, uid = uuid.uuid4(), uuid.uuid4()
    await run_handler(sessions, confirmed(oid, uid))
    [(user_id, template, rendered)] = await rows(
        sessions, "SELECT user_id, template, rendered FROM notifications"
    )
    assert (user_id, template) == (uid, "order_confirmed")
    assert str(oid) in rendered and "42.00" in rendered


async def test_order_cancelled_rendering(sessions: SM) -> None:
    oid, uid = uuid.uuid4(), uuid.uuid4()
    env = event(
        "order.cancelled",
        {"order_id": str(oid), "user_id": str(uid), "reason": "out of stock"},
        order_id=oid,
    )
    await run_handler(sessions, env)
    [(template, rendered)] = await rows(sessions, "SELECT template, rendered FROM notifications")
    assert template == "order_cancelled"
    assert "out of stock" in rendered and str(oid) in rendered


async def test_payment_refunded_rendering_uses_recorded_owner(sessions: SM) -> None:
    oid, uid = uuid.uuid4(), uuid.uuid4()
    created = event(
        "order.created",
        {"order_id": str(oid), "user_id": str(uid), "lines": [], "total_cents": 999},
        order_id=oid,
    )
    c = consumer(sessions)
    await deliver(c, created)
    assert await rows(sessions, "SELECT user_id FROM order_owners WHERE order_id=:o", o=oid) == [
        (uid,)
    ]
    assert (
        await rows(sessions, "SELECT 1 FROM notifications") == []
    )  # created only records the owner
    refunded = event(
        "payment.refunded",
        {"payment_id": str(uuid.uuid4()), "order_id": str(oid), "amount_cents": 999},
        order_id=oid,
        producer="payments",
    )
    await deliver(c, refunded)
    [(user_id, template, rendered)] = await rows(
        sessions, "SELECT user_id, template, rendered FROM notifications"
    )
    assert (user_id, template) == (uid, "payment_refunded")
    assert "9.99" in rendered and str(oid) in rendered


async def test_order_created_twice_keeps_first_owner(sessions: SM) -> None:
    oid, uid = uuid.uuid4(), uuid.uuid4()
    for u in (uid, uuid.uuid4()):
        await run_handler(
            sessions,
            event(
                "order.created",
                {"order_id": str(oid), "user_id": str(u), "lines": [], "total_cents": 1},
                order_id=oid,
            ),
        )
    assert await rows(sessions, "SELECT user_id FROM order_owners") == [(uid,)]


async def test_payment_refunded_unknown_owner_raises_retryable(sessions: SM) -> None:
    oid = uuid.uuid4()
    env = event(
        "payment.refunded",
        {"payment_id": str(uuid.uuid4()), "order_id": str(oid), "amount_cents": 5},
        order_id=oid,
        producer="payments",
    )
    with pytest.raises(UnknownOrderOwner):
        await run_handler(sessions, env)
    # Through the consumer the same failure is a counted handler failure (retry path).
    c = consumer(sessions)
    with pytest.raises(HandlerError) as ei:
        await c._apply(env, c._handlers["payment.refunded.v1"], RAW[str(env.message_id)], {})
    assert isinstance(ei.value.cause, UnknownOrderOwner)
    assert await rows(sessions, "SELECT 1 FROM inbox") == []  # rolled back: replay possible


async def test_other_payment_event_types_are_ignored(sessions: SM) -> None:
    oid = uuid.uuid4()
    env = event(
        "payment.callback",
        {
            "callback_id": str(uuid.uuid4()),
            "payment_id": str(uuid.uuid4()),
            "order_id": str(oid),
            "kind": "captured",
            "amount_cents": 10,
        },
        order_id=oid,
        producer="payments",
    )
    assert "payment.callback.v1" not in handlers()
    msg = await deliver(consumer(sessions), env)
    assert msg.acked == 1
    assert await rows(sessions, "SELECT 1 FROM notifications") == []
    assert await rows(sessions, "SELECT 1 FROM order_owners") == []
    assert await rows(sessions, "SELECT status FROM inbox") == [("processed",)]
