import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import timedelta
from typing import Any

import aio_pika
import pytest
import pytest_asyncio
from opentelemetry import propagate, trace
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind
from pg_proxy import TcpProxy
from rabbit_support import (
    EXCHANGE,
    Rabbit,
    declare_consumer_topology,
    delete_consumer_topology,
)
from shopflow_common import metrics
from shopflow_common.events.envelope import EventEnvelope
from shopflow_common.messaging import dlq
from shopflow_common.messaging.consumer import EventConsumer, Handler
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

pytestmark = pytest.mark.integration

SM = async_sessionmaker[AsyncSession]
KEY = "order.cancelled.v1"


def envelope(
    agg: uuid.UUID,
    seq: int,
    *,
    producer: str = "orders",
    message_id: uuid.UUID | None = None,
    event_type: str = "order.cancelled",
    payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "message_id": str(message_id or uuid.uuid4()),
        "type": event_type,
        "version": 1,
        "aggregate_id": str(agg),
        "aggregate_seq": seq,
        "occurred_at": "2026-12-14T10:00:00+00:00",
        "producer": producer,
        "payload": payload
        if payload is not None
        else {"order_id": str(agg), "user_id": str(uuid.uuid4()), "reason": f"seq {seq}"},
    }


async def publish(
    url: str,
    body: dict[str, Any] | bytes,
    routing_key: str = KEY,
    headers: dict[str, Any] | None = None,
) -> None:
    raw = body if isinstance(body, bytes) else json.dumps(body).encode()
    message_id = body.get("message_id") if isinstance(body, dict) else str(uuid.uuid4())
    conn = await aio_pika.connect(url)
    try:
        ch = await conn.channel()
        ex = await ch.get_exchange(EXCHANGE)
        await ex.publish(
            aio_pika.Message(
                raw,
                message_id=message_id,
                content_type="application/json",
                headers=headers or {},
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            ),
            routing_key=routing_key,
        )
    finally:
        await conn.close()


async def eventually(pred: Callable[[], Awaitable[bool]], within: float = 15) -> None:
    deadline = asyncio.get_running_loop().time() + within
    while asyncio.get_running_loop().time() < deadline:
        if await pred():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("condition not met in time")


async def queue_size(url: str, name: str) -> int:
    conn = await aio_pika.connect(url)
    try:
        ch = await conn.channel()
        q = await ch.declare_queue(name, passive=True)
        assert q.declaration_result.message_count is not None
        return q.declaration_result.message_count
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def service(rabbit: Rabbit) -> AsyncIterator[str]:
    name = f"t{uuid.uuid4().hex[:10]}"
    await declare_consumer_topology(rabbit.url, name, ["order.#", "payment.#"])
    yield name
    await delete_consumer_topology(rabbit.url, name)


Runner = Callable[..., Awaitable[EventConsumer]]


@pytest_asyncio.fixture
async def start(session_maker: SM, rabbit: Rabbit) -> AsyncIterator[Runner]:
    tasks: list[asyncio.Task[None]] = []

    async def _start(
        service: str,
        handlers: dict[str, Handler],
        session_factory: SM | None = None,
        **kw: Any,
    ) -> EventConsumer:
        consumer = EventConsumer(
            service, session_factory or session_maker, handlers, amqp_url=rabbit.url, **kw
        )
        tasks.append(asyncio.create_task(consumer.run()))
        return consumer

    yield _start
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


def recorder() -> tuple[list[int], Handler]:
    seen: list[int] = []

    async def handler(session: AsyncSession, env: EventEnvelope[Any]) -> None:
        seen.append(env.aggregate_seq)

    return seen, handler


async def scalar(sm: SM, sql: str, **params: Any) -> Any:
    async with sm() as s:
        return (await s.execute(text(sql), params)).scalar()


async def test_duplicate_delivery_applies_once(
    session_maker: SM, rabbit: Rabbit, service: str, start: Runner
) -> None:
    seen, handler = recorder()
    await start(service, {KEY: handler})
    agg = uuid.uuid4()
    body = envelope(agg, 1)
    await publish(rabbit.url, body)
    await publish(rabbit.url, body)  # redelivery of the very same message_id
    await publish(rabbit.url, envelope(agg, 2))  # marker: processed after the duplicate
    await eventually(lambda: _len_is(seen, 2))
    await asyncio.sleep(0.3)
    assert seen == [1, 2]
    assert (
        await scalar(session_maker, "SELECT count(*) FROM inbox WHERE aggregate_id=:a", a=agg) == 2
    )
    assert await queue_size(rabbit.url, f"{service}.events") == 0  # duplicate acked


async def _len_is(seq: list[Any], n: int) -> bool:
    return len(seq) >= n


async def test_future_event_parked_then_applied_in_order(
    session_maker: SM, rabbit: Rabbit, service: str, start: Runner
) -> None:
    seen, handler = recorder()
    await start(service, {KEY: handler})
    agg = uuid.uuid4()
    later = envelope(agg, 2)
    await publish(rabbit.url, later)

    async def parked() -> bool:
        st = await scalar(
            session_maker, "SELECT status FROM inbox WHERE message_id=:m", m=later["message_id"]
        )
        return bool(st == "parked")

    await eventually(parked)
    assert seen == []
    await publish(rabbit.url, envelope(agg, 1))
    await eventually(lambda: _len_is(seen, 2))
    assert seen == [1, 2]
    assert (
        await scalar(
            session_maker,
            "SELECT last_seq FROM consumer_position WHERE producer='orders' AND aggregate_id=:a",
            a=agg,
        )
        == 2
    )
    assert (
        await scalar(
            session_maker,
            "SELECT count(*) FROM inbox WHERE aggregate_id=:a AND status='processed'",
            a=agg,
        )
        == 2
    )
    # Stale (seq <= last) is acked and recorded without running the handler.
    await publish(rabbit.url, envelope(agg, 1))
    await eventually(
        lambda: _count_is(
            session_maker, "SELECT count(*) FROM inbox WHERE aggregate_id=:a", 3, a=agg
        )
    )
    assert seen == [1, 2]


async def _count_is(sm: SM, sql: str, n: int, **params: Any) -> bool:
    return bool(await scalar(sm, sql, **params) == n)


async def test_same_aggregate_from_different_producers_is_ordered_independently(
    session_maker: SM, rabbit: Rabbit, service: str, start: Runner
) -> None:
    seen, handler = recorder()
    await start(service, {KEY: handler})
    agg = uuid.uuid4()
    await publish(rabbit.url, envelope(agg, 1, producer="orders"))
    await publish(rabbit.url, envelope(agg, 1, producer="payments"))
    await eventually(lambda: _len_is(seen, 2))
    assert seen == [1, 1]


def _dlq_message(msgs: list[dlq.DlqMessage], message_id: str) -> dlq.DlqMessage:
    found = [m for m in msgs if m.message_id == message_id]
    assert len(found) == 1, msgs
    return found[0]


async def test_failing_handler_goes_to_dlq_after_5_attempts(
    session_maker: SM, rabbit: Rabbit, service: str, start: Runner
) -> None:
    calls: list[int] = []

    async def boom(session: AsyncSession, env: EventEnvelope[Any]) -> None:
        calls.append(env.aggregate_seq)
        raise RuntimeError("handler exploded")

    await start(service, {KEY: boom})
    body = envelope(uuid.uuid4(), 1)
    await publish(rabbit.url, body)
    await eventually(lambda: _queue_has(rabbit.url, f"{service}.dlq", 1), within=20)
    msgs = await dlq.list_messages(rabbit.url, service)
    m = _dlq_message(msgs, body["message_id"])
    assert len(calls) == 5  # "failed 5 times": first delivery + 4 retries
    assert m.headers["x-retry-count"] == 4
    assert m.headers["x-death-reason"] == "RuntimeError: handler exploded"
    assert "x-failed-at" in m.headers
    death_queues = sorted(d["queue"] for d in m.headers["x-death"])
    assert death_queues == [f"{service}.retry.{n}" for n in range(1, 5)]  # one pass per level
    assert all(d["count"] == 1 for d in m.headers["x-death"])
    assert json.loads(m.body) == body  # original body
    assert metrics.DLQ_MESSAGES.labels(queue=f"{service}.dlq")._value.get() == 1
    assert (
        await scalar(
            session_maker, "SELECT count(*) FROM inbox WHERE message_id=:m", m=body["message_id"]
        )
        == 0
    )


async def _queue_has(url: str, name: str, n: int) -> bool:
    return await queue_size(url, name) == n


async def test_handler_and_inbox_rollback_together(
    session_maker: SM, rabbit: Rabbit, service: str, start: Runner
) -> None:
    async with session_maker() as s, s.begin():
        await s.execute(text("CREATE TABLE IF NOT EXISTS side_effect (id uuid PRIMARY KEY)"))
    calls = 0

    async def writes_then_fails(session: AsyncSession, env: EventEnvelope[Any]) -> None:
        nonlocal calls
        calls += 1
        await session.execute(text("INSERT INTO side_effect VALUES (:id)"), {"id": uuid.uuid4()})
        raise ValueError("after write")

    await start(service, {KEY: writes_then_fails}, max_attempts=1)
    agg = uuid.uuid4()
    body = envelope(agg, 1)
    await publish(rabbit.url, body)
    await eventually(lambda: _queue_has(rabbit.url, f"{service}.dlq", 1))
    assert calls == 1  # max_attempts=1: the first failure goes to the DLQ
    assert await scalar(session_maker, "SELECT count(*) FROM side_effect") == 0
    assert (
        await scalar(session_maker, "SELECT count(*) FROM inbox WHERE aggregate_id=:a", a=agg) == 0
    )
    assert (
        await scalar(
            session_maker, "SELECT count(*) FROM consumer_position WHERE aggregate_id=:a", a=agg
        )
        == 0
    )


async def test_dlq_replay_reprocesses(
    session_maker: SM, rabbit: Rabbit, service: str, start: Runner
) -> None:
    broken = True
    seen: list[int] = []

    async def flaky(session: AsyncSession, env: EventEnvelope[Any]) -> None:
        if broken:
            raise RuntimeError("down")
        seen.append(env.aggregate_seq)

    await start(service, {KEY: flaky}, max_attempts=1)
    body = envelope(uuid.uuid4(), 1)
    await publish(rabbit.url, body)
    await eventually(lambda: _queue_has(rabbit.url, f"{service}.dlq", 1))
    broken = False
    assert await dlq.replay(rabbit.url, service, body["message_id"]) == 1
    await eventually(lambda: _len_is(seen, 1))
    assert seen == [1]
    assert await queue_size(rabbit.url, f"{service}.dlq") == 0
    assert metrics.DLQ_MESSAGES.labels(queue=f"{service}.dlq")._value.get() == 0
    # Replaying a message that was already processed is a no-op thanks to inbox dedup.
    await dlq.replay(rabbit.url, service, body["message_id"])
    await publish(rabbit.url, body)
    await asyncio.sleep(0.5)
    assert seen == [1]


async def test_poison_message_goes_to_dlq_without_retries(
    session_maker: SM, rabbit: Rabbit, service: str, start: Runner
) -> None:
    seen, handler = recorder()
    await start(service, {KEY: handler})
    agg = uuid.uuid4()
    unknown = envelope(agg, 1, event_type="order.teleported")
    invalid = envelope(agg, 1, payload={"order_id": "not-a-uuid"})
    await publish(rabbit.url, unknown)
    await publish(rabbit.url, invalid)
    await publish(rabbit.url, b"{not json")
    odd: dict[str, Any] = {"message_id": str(uuid.uuid4()), "type": ["order"], "version": 1}
    await publish(rabbit.url, odd)
    await eventually(lambda: _queue_has(rabbit.url, f"{service}.dlq", 4))
    msgs = await dlq.list_messages(rabbit.url, service)
    reasons = {m.message_id: str(m.headers["x-death-reason"]) for m in msgs}
    assert "UnknownEventError" in reasons[unknown["message_id"]]
    assert "ValidationError" in reasons[invalid["message_id"]]
    assert reasons[odd["message_id"]].startswith("TypeError")
    assert all("x-retry-count" not in m.headers for m in msgs)  # never retried
    assert all("x-death" not in m.headers for m in msgs)
    assert seen == []
    assert (
        await scalar(session_maker, "SELECT count(*) FROM inbox WHERE aggregate_id=:a", a=agg) == 0
    )


async def test_gap_timeout_parks_then_dlq(
    session_maker: SM, rabbit: Rabbit, service: str, start: Runner
) -> None:
    seen, handler = recorder()
    consumer = await start(service, {KEY: handler}, gap_timeout=timedelta(milliseconds=600))
    agg = uuid.uuid4()
    body = envelope(agg, 3)  # seq 1 and 2 never arrive
    await publish(
        rabbit.url, body, headers={"traceparent": "00-" + "a" * 32 + "-" + "b" * 16 + "-01"}
    )
    await eventually(
        lambda: _count_is(
            session_maker,
            "SELECT count(*) FROM inbox WHERE status='parked' AND aggregate_id=:a",
            1,
            a=agg,
        )
    )
    assert await consumer.sweep_gaps() == 0  # not old enough yet
    await asyncio.sleep(0.7)
    # (the periodic sweeper in run() may win the race; either way the row ends up in the DLQ)
    await consumer.sweep_gaps()
    await eventually(lambda: _queue_has(rabbit.url, f"{service}.dlq", 1))
    m = _dlq_message(await dlq.list_messages(rabbit.url, service), body["message_id"])
    assert m.headers["x-death-reason"] == "gap"
    assert m.headers["traceparent"].startswith("00-" + "a" * 32)
    assert json.loads(m.body) == body
    assert (
        await scalar(session_maker, "SELECT count(*) FROM inbox WHERE aggregate_id=:a", a=agg) == 0
    )
    assert metrics.DLQ_MESSAGES.labels(queue=f"{service}.dlq")._value.get() == 1
    assert seen == []


def _sdk_provider() -> TracerProvider:
    provider = trace.get_tracer_provider()
    if not isinstance(provider, TracerProvider):
        provider = TracerProvider()
        trace.set_tracer_provider(provider)
        provider = trace.get_tracer_provider()
    assert isinstance(provider, TracerProvider)
    return provider


async def test_consumer_span_continues_producer_trace(
    rabbit: Rabbit, service: str, start: Runner
) -> None:
    exporter = InMemorySpanExporter()
    provider = _sdk_provider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    seen_trace_ids: list[int] = []

    async def handler(session: AsyncSession, env: EventEnvelope[Any]) -> None:
        seen_trace_ids.append(trace.get_current_span().get_span_context().trace_id)

    await start(service, {KEY: handler})
    with provider.get_tracer("producer").start_as_current_span("produce") as span:
        producer_ctx = span.get_span_context()
        carrier: dict[str, str] = {}
        propagate.inject(carrier)
    body = envelope(uuid.uuid4(), 1)
    await publish(rabbit.url, body, headers=carrier)
    await eventually(lambda: _len_is(seen_trace_ids, 1))
    assert seen_trace_ids == [producer_ctx.trace_id]

    def ours(s: ReadableSpan) -> bool:
        return bool(
            s.attributes is not None
            and s.attributes.get("messaging.message.id") == body["message_id"]
        )

    await eventually(lambda: _any(exporter.get_finished_spans(), ours))
    span_ = next(s for s in exporter.get_finished_spans() if ours(s))
    assert span_.kind is SpanKind.CONSUMER
    assert span_.context is not None and span_.context.trace_id == producer_ctx.trace_id
    assert span_.parent is not None and span_.parent.span_id == producer_ctx.span_id


async def _any(spans: Any, pred: Callable[[ReadableSpan], bool]) -> bool:
    return any(pred(s) for s in spans)


async def test_retried_message_returns_only_to_own_queue(
    rabbit: Rabbit, service: str, start: Runner
) -> None:
    other = f"t{uuid.uuid4().hex[:10]}"
    await declare_consumer_topology(rabbit.url, other, [KEY])  # same binding, nobody consuming
    try:
        attempts = 0

        async def fails_once(session: AsyncSession, env: EventEnvelope[Any]) -> None:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise RuntimeError("transient")

        await start(service, {KEY: fails_once})
        await publish(rabbit.url, envelope(uuid.uuid4(), 1))
        await eventually(lambda: _ge(lambda: attempts, 2))
        await asyncio.sleep(0.3)
        assert attempts == 2
        assert await queue_size(rabbit.url, f"{other}.events") == 1  # only the original
        assert await queue_size(rabbit.url, f"{service}.dlq") == 0
    finally:
        await delete_consumer_topology(rabbit.url, other)


async def _ge(get: Callable[[], int], n: int) -> bool:
    return get() >= n


async def test_consumer_resumes_after_broker_restart(
    session_maker: SM, rabbit: Rabbit, service: str, start: Runner
) -> None:
    seen, handler = recorder()
    await start(service, {KEY: handler})
    agg = uuid.uuid4()
    await publish(rabbit.url, envelope(agg, 1))
    await eventually(lambda: _len_is(seen, 1))
    wrapped = rabbit.container.get_wrapped_container()
    wrapped.stop()
    wrapped.start()
    await eventually(lambda: _broker_up(rabbit.url), within=60)
    await publish(rabbit.url, envelope(agg, 2))
    await eventually(lambda: _len_is(seen, 2), within=60)
    assert seen == [1, 2]


async def _broker_up(url: str) -> bool:
    try:
        conn = await aio_pika.connect(url, timeout=2)
    except Exception:  # noqa: BLE001
        return False
    await conn.close()
    return True


@pytest_asyncio.fixture
async def proxied(pg_url: str, session_maker: SM) -> AsyncIterator[tuple[TcpProxy, SM]]:
    """A session maker whose connections go through a cuttable TCP proxy."""
    url = make_url(pg_url)
    proxy = TcpProxy(url.host or "127.0.0.1", url.port or 5432)
    await proxy.start()
    engine = create_async_engine(url.set(host="127.0.0.1", port=proxy.port))
    yield proxy, async_sessionmaker(engine, expire_on_commit=False)
    await proxy.close()
    await engine.dispose()


async def test_database_outage_longer_than_retry_window_does_not_dlq(
    rabbit: Rabbit, service: str, start: Runner, proxied: tuple[TcpProxy, SM]
) -> None:
    proxy, sm = proxied
    seen, handler = recorder()
    await start(service, {KEY: handler}, session_factory=sm)
    agg = uuid.uuid4()
    await publish(rabbit.url, envelope(agg, 1))
    await eventually(lambda: _len_is(seen, 1))  # pool is warm: live connections get cut
    await proxy.cut()  # real connection-level outage: connections reset, connects refused
    try:
        await publish(rabbit.url, envelope(agg, 2))
        # The test retry window is 50+100+200+400 ms; the outage lasts far longer.
        await asyncio.sleep(2.5)
        assert seen == [1]
        assert await queue_size(rabbit.url, f"{service}.dlq") == 0
    finally:
        await proxy.restore()
    await eventually(lambda: _len_is(seen, 2))
    assert seen == [1, 2]
    assert await queue_size(rabbit.url, f"{service}.dlq") == 0


async def test_infrastructure_requeue_cap_counts_an_attempt(
    rabbit: Rabbit, service: str, start: Runner, proxied: tuple[TcpProxy, SM]
) -> None:
    proxy, sm = proxied
    seen, handler = recorder()
    await start(service, {KEY: handler}, session_factory=sm, max_attempts=1, max_infra_requeues=2)
    first = uuid.uuid4()
    await publish(rabbit.url, envelope(first, 1))
    # Cut only after the first message is committed: the handler having run is not enough,
    # a cut inside its transaction would dead-letter that message instead of the one below.
    await eventually(
        lambda: _count_is(
            sm,
            "SELECT count(*) FROM inbox WHERE aggregate_id=:a AND status='processed'",
            1,
            a=first,
        )
    )
    await proxy.cut()
    try:
        body = envelope(uuid.uuid4(), 1)
        await publish(rabbit.url, body)
        await eventually(lambda: _queue_has(rabbit.url, f"{service}.dlq", 1))
    finally:
        await proxy.restore()
    m = _dlq_message(await dlq.list_messages(rabbit.url, service), body["message_id"])
    assert m.headers["x-death-reason"]  # the connection error is kept as the reason
    assert seen == [1]


async def test_consumer_side_db_error_counts_attempt_and_dlqs(
    rabbit: Rabbit, service: str, start: Runner
) -> None:
    seen, handler = recorder()
    await start(service, {KEY: handler})
    bad = envelope(uuid.uuid4(), 2**31)  # does not fit inbox.aggregate_seq (int4)
    await publish(rabbit.url, bad)
    await publish(rabbit.url, envelope(uuid.uuid4(), 1))
    await eventually(lambda: _len_is(seen, 1))  # the queue is not halted behind `bad`
    await eventually(lambda: _queue_has(rabbit.url, f"{service}.dlq", 1))
    m = _dlq_message(await dlq.list_messages(rabbit.url, service), bad["message_id"])
    assert m.headers["x-retry-count"] == 4  # 5 counted attempts
    assert "int32" in str(m.headers["x-death-reason"])
    assert seen == [1]


async def test_handler_catching_integrity_error_does_not_halt_queue(
    session_maker: SM, rabbit: Rabbit, service: str, start: Runner
) -> None:
    async with session_maker() as s, s.begin():
        await s.execute(text("CREATE TABLE IF NOT EXISTS uniq (id int PRIMARY KEY)"))
        await s.execute(text("INSERT INTO uniq VALUES (1) ON CONFLICT DO NOTHING"))
    poisoned = uuid.uuid4()
    seen: list[uuid.UUID] = []

    async def handler(session: AsyncSession, env: EventEnvelope[Any]) -> None:
        if env.aggregate_id == poisoned:
            try:  # "idempotency" without a savepoint: aborts the transaction
                await session.execute(text("INSERT INTO uniq VALUES (1)"))
            except IntegrityError:
                pass
            return
        seen.append(env.aggregate_id)

    await start(service, {KEY: handler})
    good = uuid.uuid4()
    bad = envelope(poisoned, 1)
    await publish(rabbit.url, bad)
    await publish(rabbit.url, envelope(good, 1))
    await eventually(lambda: _len_is(seen, 1))
    assert seen == [good]
    await eventually(lambda: _queue_has(rabbit.url, f"{service}.dlq", 1))
    m = _dlq_message(await dlq.list_messages(rabbit.url, service), bad["message_id"])
    assert m.headers["x-retry-count"] == 4
    assert (
        await scalar(session_maker, "SELECT count(*) FROM inbox WHERE aggregate_id=:a", a=poisoned)
        == 0
    )


async def test_stranded_parked_successor_is_drained_at_startup(
    session_maker: SM, rabbit: Rabbit, service: str, start: Runner
) -> None:
    agg = uuid.uuid4()
    body = envelope(agg, 2)
    async with session_maker() as s, s.begin():  # crash after commit+ack, before drain
        await s.execute(
            text(
                "INSERT INTO consumer_position (producer, aggregate_id, last_seq) "
                "VALUES ('orders', :a, 1)"
            ),
            {"a": agg},
        )
        await s.execute(
            text(
                "INSERT INTO inbox (message_id, producer, aggregate_id, aggregate_seq, status, "
                "body, headers) VALUES (:m, 'orders', :a, 2, 'parked', CAST(:b AS jsonb), "
                "'{}'::jsonb)"
            ),
            {"m": uuid.UUID(body["message_id"]), "a": agg, "b": json.dumps(body)},
        )
    seen, handler = recorder()
    await start(service, {KEY: handler})  # default gap_timeout: 10 min
    await eventually(lambda: _len_is(seen, 1), within=5)
    assert seen == [2]
    assert (
        await scalar(
            session_maker,
            "SELECT last_seq FROM consumer_position WHERE producer='orders' AND aggregate_id=:a",
            a=agg,
        )
        == 2
    )


ORDER_CREATED = {
    "lines": [],
    "total_cents": 100,
}


async def test_registered_event_without_handler_is_ignored_in_order(
    session_maker: SM, rabbit: Rabbit, service: str, start: Runner
) -> None:
    """Whole-stream subscription: order.created has no handler but advances the position."""
    confirmed: list[int] = []

    async def on_confirmed(session: AsyncSession, env: EventEnvelope[Any]) -> None:
        confirmed.append(env.aggregate_seq)

    await start(service, {"order.confirmed.v1": on_confirmed})
    agg = uuid.uuid4()
    created = envelope(
        agg,
        1,
        event_type="order.created",
        payload={"order_id": str(agg), "user_id": str(uuid.uuid4()), **ORDER_CREATED},
    )
    conf = envelope(
        agg,
        2,
        event_type="order.confirmed",
        payload={
            "order_id": str(agg),
            "user_id": str(uuid.uuid4()),
            "total_cents": 100,
            "reservation_id": str(uuid.uuid4()),
            "payment_id": str(uuid.uuid4()),
        },
    )
    await publish(rabbit.url, created, routing_key="order.created.v1")
    await publish(rabbit.url, conf, routing_key="order.confirmed.v1")
    await eventually(lambda: _len_is(confirmed, 1))
    assert confirmed == [2]
    assert (
        await scalar(
            session_maker,
            "SELECT last_seq FROM consumer_position WHERE producer='orders' AND aggregate_id=:a",
            a=agg,
        )
        == 2
    )
    statuses = await scalar(
        session_maker,
        "SELECT array_agg(status ORDER BY aggregate_seq) FROM inbox WHERE aggregate_id=:a",
        a=agg,
    )
    assert statuses == ["processed", "processed"]  # confirmed was never parked
    assert await queue_size(rabbit.url, f"{service}.dlq") == 0


async def test_failed_parked_event_retried_alone_current_stays_committed(
    session_maker: SM, rabbit: Rabbit, service: str, start: Runner
) -> None:
    calls: list[int] = []
    failed_once = False

    async def handler(session: AsyncSession, env: EventEnvelope[Any]) -> None:
        nonlocal failed_once
        calls.append(env.aggregate_seq)
        if env.aggregate_seq == 2 and not failed_once:
            failed_once = True
            raise RuntimeError("seq 2 fails once")

    await start(service, {KEY: handler})
    agg = uuid.uuid4()
    later = envelope(agg, 2)
    await publish(rabbit.url, later)
    await eventually(
        lambda: _count_is(
            session_maker,
            "SELECT count(*) FROM inbox WHERE status='parked' AND aggregate_id=:a",
            1,
            a=agg,
        )
    )
    await publish(rabbit.url, envelope(agg, 1))
    await eventually(lambda: _len_is(calls, 3))
    await asyncio.sleep(0.3)
    assert calls == [1, 2, 2]  # seq 1 ran exactly once: its commit was not undone
    assert (
        await scalar(
            session_maker,
            "SELECT last_seq FROM consumer_position WHERE producer='orders' AND aggregate_id=:a",
            a=agg,
        )
        == 2
    )
    assert (
        await scalar(
            session_maker,
            "SELECT count(*) FROM inbox WHERE aggregate_id=:a AND status='processed'",
            a=agg,
        )
        == 2
    )
    assert await queue_size(rabbit.url, f"{service}.dlq") == 0


async def test_prune_inbox_keeps_position_and_stale_detection(
    session_maker: SM, rabbit: Rabbit, service: str, start: Runner
) -> None:
    seen, handler = recorder()
    consumer = await start(service, {KEY: handler})
    agg = uuid.uuid4()
    first = envelope(agg, 1)
    await publish(rabbit.url, first)
    await publish(rabbit.url, envelope(agg, 3))  # parked
    await eventually(
        lambda: _count_is(
            session_maker, "SELECT count(*) FROM inbox WHERE aggregate_id=:a", 2, a=agg
        )
    )
    async with session_maker() as s, s.begin():
        await s.execute(
            text("UPDATE inbox SET received_at = now() - interval '8 days' WHERE aggregate_id=:a"),
            {"a": agg},
        )
    assert await consumer.prune_inbox(older_than=timedelta(days=7)) == 1
    rows = await scalar(
        session_maker,
        "SELECT array_agg(status) FROM inbox WHERE aggregate_id=:a",
        a=agg,
    )
    assert rows == ["parked"]  # parked rows are the gap sweeper's business
    assert (
        await scalar(
            session_maker,
            "SELECT last_seq FROM consumer_position WHERE producer='orders' AND aggregate_id=:a",
            a=agg,
        )
        == 1
    )
    # A redelivery of the pruned message is no longer deduplicated by the inbox, but the
    # kept position still classifies it as stale: the handler does not run again.
    await publish(rabbit.url, first)
    await eventually(
        lambda: _count_is(
            session_maker,
            "SELECT count(*) FROM inbox WHERE aggregate_id=:a AND status='processed'",
            1,
            a=agg,
        )
    )
    await asyncio.sleep(0.2)
    assert seen == [1]
