import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import aio_pika
import pytest
import pytest_asyncio
import structlog
from opentelemetry import context as otel_context
from opentelemetry.instrumentation.aio_pika import AioPikaInstrumentor
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind
from rabbit_support import EXCHANGE, Rabbit
from shopflow_common import metrics
from shopflow_common.events.orders import OrderCancelledV1
from shopflow_common.outbox import (
    AmqpSink,
    OutboxRelay,
    OutboxRow,
    PermanentDeliveryError,
    add_event,
)
from shopflow_common.telemetry import stored_context
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

pytestmark = pytest.mark.integration

SM = async_sessionmaker[AsyncSession]


def _payload() -> OrderCancelledV1:
    return OrderCancelledV1(order_id=uuid.uuid4(), user_id=uuid.uuid4(), reason="test")


async def _add(sm: SM, agg: uuid.UUID | None = None, **kw: object) -> uuid.UUID:
    async with sm() as s, s.begin():
        env = await add_event(
            s,
            "order.cancelled",
            1,
            agg or uuid.uuid4(),
            _payload(),
            producer="orders",
            **kw,  # type: ignore[arg-type]
        )
    return env.message_id


@pytest_asyncio.fixture
async def queue(rabbit: Rabbit) -> AsyncIterator[aio_pika.abc.AbstractQueue]:
    conn = await aio_pika.connect(rabbit.url)
    ch = await conn.channel()
    ex = await ch.declare_exchange(EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True)
    q = await ch.declare_queue(f"t-{uuid.uuid4().hex}", durable=True)
    await q.bind(ex, routing_key="#")
    yield q
    await conn.close()


async def _drain(q: aio_pika.abc.AbstractQueue, expect: int, wait: float = 15) -> list[str]:
    got: list[str] = []
    deadline = asyncio.get_event_loop().time() + wait
    while len(got) < expect and asyncio.get_event_loop().time() < deadline:
        m = await q.get(fail=False, no_ack=True)
        if m is None:
            await asyncio.sleep(0.1)
            continue
        got.append(str(m.message_id))
    return got


def _relay(sm: SM, rabbit: Rabbit, service: str = "orders") -> OutboxRelay:
    return OutboxRelay(
        {"amqp": AmqpSink(rabbit.url, timeout=2)}, sm, service=service, poll_interval=0.05
    )


async def test_rolled_back_tx_publishes_nothing(
    session_maker: SM, rabbit: Rabbit, queue: aio_pika.abc.AbstractQueue
) -> None:
    async with session_maker() as s:
        await add_event(s, "order.cancelled", 1, uuid.uuid4(), _payload(), producer="orders")
        await s.rollback()
    relay = _relay(session_maker, rabbit)
    try:
        assert await relay.run_once() == 0
    finally:
        await relay.close()
    assert await _drain(queue, 1, wait=1) == []
    async with session_maker() as s:
        assert (await s.execute(text("SELECT count(*) FROM outbox"))).scalar_one() == 0
        assert (
            await s.execute(text("SELECT count(*) FROM outbox_aggregate_seq"))
        ).scalar_one() == 0


async def test_events_published_in_insert_order(
    session_maker: SM, rabbit: Rabbit, queue: aio_pika.abc.AbstractQueue
) -> None:
    ids = [str(await _add(session_maker)) for _ in range(25)]
    relay = _relay(session_maker, rabbit)
    try:
        assert await relay.run_once() == 25
    finally:
        await relay.close()
    assert await _drain(queue, 25) == ids
    async with session_maker() as s:
        assert (
            await s.execute(text("SELECT count(*) FROM outbox WHERE published_at IS NULL"))
        ).scalar_one() == 0
    assert metrics.OUTBOX_BACKLOG.labels(service="orders")._value.get() == 25  # backlog before send


async def test_add_event_assigns_gapless_seq_per_aggregate(session_maker: SM) -> None:
    a, b = uuid.uuid4(), uuid.uuid4()
    for agg in (a, b, a, a, b, a, b, b):
        await _add(session_maker, agg)
    async with session_maker() as s:
        rows = (
            await s.execute(
                text(
                    "SELECT aggregate_id, array_agg(aggregate_seq ORDER BY id) "
                    "FROM outbox GROUP BY aggregate_id"
                )
            )
        ).all()
    seqs = {r[0]: r[1] for r in rows}
    assert seqs[a] == [1, 2, 3, 4]
    assert seqs[b] == [1, 2, 3, 4]


async def test_seq_counter_is_per_sink(session_maker: SM) -> None:
    """Webhook-sink rows must not leave gaps in the AMQP stream of the same aggregate."""
    agg = uuid.uuid4()
    for sink in ("amqp", "webhook", "amqp", "webhook", "amqp"):
        await _add(session_maker, agg, sink=sink)
    async with session_maker() as s:
        rows = (
            await s.execute(
                text(
                    "SELECT sink, array_agg(aggregate_seq ORDER BY id) FROM outbox "
                    "WHERE aggregate_id = :a GROUP BY sink"
                ),
                {"a": agg},
            )
        ).all()
    assert dict(rows) == {"amqp": [1, 2, 3], "webhook": [1, 2]}


async def test_traceparent_stored_in_headers(session_maker: SM) -> None:
    tracer = TracerProvider().get_tracer("test")
    with tracer.start_as_current_span("op") as span:
        await _add(session_maker)
        trace_id = format(span.get_span_context().trace_id, "032x")
    async with session_maker() as s:
        headers = (await s.execute(text("SELECT headers FROM outbox"))).scalar_one()
    assert headers["traceparent"].split("-")[1] == trace_id


async def test_only_one_relay_leader(session_maker: SM, rabbit: Rabbit) -> None:
    await _add(session_maker)
    r1, r2 = _relay(session_maker, rabbit), _relay(session_maker, rabbit)
    other = _relay(session_maker, rabbit, service="payments")
    try:
        assert await r1.run_once() == 1
        await _add(session_maker)
        assert await r2.run_once() == 0  # r1 holds the lock
        assert r1.is_leader and not r2.is_leader
        assert await other.run_once() == 1  # different service key, own lock
        await r1.close()  # leader goes away -> follower takes over
        assert await r2.run_once() == 0  # other already published the remaining row
        await _add(session_maker)
        assert await r2.run_once() == 1
        assert r2.is_leader
    finally:
        for r in (r1, r2, other):
            await r.close()


async def test_leadership_reacquired_after_connection_drop(
    session_maker: SM, rabbit: Rabbit
) -> None:
    r1, r2 = _relay(session_maker, rabbit), _relay(session_maker, rabbit)
    try:
        await _add(session_maker)
        assert await r1.run_once() == 1
        async with session_maker() as s:  # kill the leader's dedicated backend
            await s.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_locks "
                    "WHERE locktype='advisory' AND granted"
                )
            )
        await _add(session_maker)
        assert await r2.run_once() == 1  # lock freed, follower leads
        assert not r1.is_leader or await r1.run_once() == 0
    finally:
        for r in (r1, r2):
            await r.close()


async def test_relay_resumes_after_broker_restart(
    session_maker: SM, rabbit: Rabbit, queue: aio_pika.abc.AbstractQueue
) -> None:
    ids = {str(await _add(session_maker)) for _ in range(3)}
    relay = _relay(session_maker, rabbit)
    try:
        assert await relay.run_once() == 3
        wrapped = rabbit.container.get_wrapped_container()
        wrapped.stop()
        ids |= {str(await _add(session_maker)) for _ in range(10)}
        assert await relay.run_once() == 0  # broker down: raises inside, nothing marked
        wrapped.start()
        task = asyncio.create_task(relay.run())
        try:
            async with session_maker() as s:
                for _ in range(300):
                    n = (
                        await s.execute(
                            text("SELECT count(*) FROM outbox WHERE published_at IS NULL")
                        )
                    ).scalar_one()
                    await s.rollback()
                    if n == 0:
                        break
                    await asyncio.sleep(0.2)
            assert n == 0
        finally:
            task.cancel()
    finally:
        await relay.close()
    # queue is durable and messages persistent -> they survive the broker restart
    conn = await aio_pika.connect(rabbit.url)
    try:
        ch = await conn.channel()
        q = await ch.get_queue(queue.name)
        got = set(await _drain(q, 13, wait=10))
    finally:
        await conn.close()
    assert ids <= got


class _Stub:
    def __init__(self, permanent_for: int | None) -> None:
        self.permanent_for = permanent_for
        self.sent: list[int] = []

    async def send(self, row: OutboxRow) -> None:
        if row.id == self.permanent_for:
            raise PermanentDeliveryError("nope")
        self.sent.append(row.id)


async def test_permanent_failure_marks_failed_and_continues(session_maker: SM) -> None:
    for _ in range(3):
        await _add(session_maker)
    async with session_maker() as s:
        ids = [r[0] for r in (await s.execute(text("SELECT id FROM outbox ORDER BY id"))).all()]
    stub = _Stub(permanent_for=ids[1])
    relay = OutboxRelay({"amqp": stub}, session_maker, service="orders")
    try:
        assert await relay.run_once() == 3
    finally:
        await relay.close()
    assert stub.sent == [ids[0], ids[2]]
    async with session_maker() as s:
        rows = (
            await s.execute(text("SELECT id, failed, published_at FROM outbox ORDER BY id"))
        ).all()
    assert [r[1] for r in rows] == [False, True, False]
    assert all(r[2] is not None for r in rows)


class _Down:
    """A sink that is unreachable: every send fails transiently (or hangs, if `hang`)."""

    def __init__(self, hang: bool = False) -> None:
        self.hang = hang
        self.attempts = 0

    async def send(self, row: OutboxRow) -> None:
        self.attempts += 1
        if self.hang:
            await asyncio.Event().wait()
        raise ConnectionError("broker down")


async def _unpublished(sm: SM) -> dict[str, int]:
    async with sm() as s:
        rows = (
            await s.execute(
                text("SELECT sink, count(*) FROM outbox WHERE published_at IS NULL GROUP BY sink")
            )
        ).all()
    return {sink: n for sink, n in rows}


async def test_failing_sink_does_not_hold_back_another_sinks_rows(session_maker: SM) -> None:
    """Head-of-line regression: an AMQP row queued while the broker is down must not block a
    LATER webhook row (payments: a refund event must never stall payment callbacks)."""
    await _add(session_maker)  # amqp, id 1
    await _add(session_maker, sink="webhook")  # id 2, behind the stuck amqp row
    down, webhook = _Down(), _Stub(permanent_for=None)
    relay = OutboxRelay({"amqp": down, "webhook": webhook}, session_maker, service="payments")
    try:
        assert await relay.run_once() == 1
        assert len(webhook.sent) == 1 and down.attempts == 1
        assert await _unpublished(session_maker) == {"amqp": 1}
        # The backlog gauge stays service-wide (all sinks), as before.
        assert metrics.OUTBOX_BACKLOG.labels(service="payments")._value.get() == 2
    finally:
        await relay.close()


async def test_hanging_sink_does_not_delay_another_sink_in_run(session_maker: SM) -> None:
    """In the running loop each sink is its own task: a send that never returns (a broker
    connect stuck in its timeout) does not delay the other sink at all."""
    await _add(session_maker)  # amqp
    await _add(session_maker, sink="webhook")
    down, webhook = _Down(hang=True), _Stub(permanent_for=None)
    relay = OutboxRelay(
        {"amqp": down, "webhook": webhook}, session_maker, service="payments", poll_interval=0.05
    )
    task = asyncio.create_task(relay.run())
    try:
        for _ in range(100):
            if webhook.sent:
                break
            await asyncio.sleep(0.05)
        assert len(webhook.sent) == 1
        await _add(session_maker, sink="webhook")  # keeps flowing while amqp hangs
        for _ in range(100):
            if len(webhook.sent) == 2:
                break
            await asyncio.sleep(0.05)
        assert len(webhook.sent) == 2
        assert down.attempts == 1  # still stuck in its first send
        assert await _unpublished(session_maker) == {"amqp": 1}
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await relay.close()


async def test_rows_for_a_sink_without_a_lane_are_reported_once(session_maker: SM) -> None:
    """A row whose sink no lane serves is never sent; it must not go unnoticed: it stays in
    the backlog gauge and the relay warns once per such sink name (not on every poll)."""
    await _add(session_maker)  # amqp
    await _add(session_maker, sink="sms")
    await _add(session_maker, sink="sms")
    amqp, webhook = _Stub(permanent_for=None), _Stub(permanent_for=None)
    relay = OutboxRelay({"amqp": amqp, "webhook": webhook}, session_maker, service="payments")
    try:
        with structlog.testing.capture_logs() as logs:
            assert await relay.run_once() == 1
            assert await relay.run_once() == 0
            await _add(session_maker, sink="sms")
            assert await relay.run_once() == 0
        warnings = [e for e in logs if e["event"] == "outbox_rows_without_sink"]
        assert warnings == [
            {
                "event": "outbox_rows_without_sink",
                "log_level": "warning",
                "service": "payments",
                "sink": "sms",
                "rows": 2,
                "known_sinks": ["amqp", "webhook"],
            }
        ]
        assert len(amqp.sent) == 1 and webhook.sent == []
        assert await _unpublished(session_maker) == {"sms": 3}
        assert metrics.OUTBOX_BACKLOG.labels(service="payments")._value.get() == 3
    finally:
        await relay.close()


async def test_each_sink_has_its_own_leader(session_maker: SM) -> None:
    """Leadership is per (service, sink): two relays of one service may lead different sinks,
    and a sink is never relayed by two leaders at once."""
    amqp_only = OutboxRelay({"amqp": _Stub(None)}, session_maker, service="payments")
    webhook_only = OutboxRelay({"webhook": _Stub(None)}, session_maker, service="payments")
    both = OutboxRelay(
        {"amqp": _Stub(None), "webhook": _Stub(None)}, session_maker, service="payments"
    )
    try:
        await _add(session_maker)
        await _add(session_maker, sink="webhook")
        assert await amqp_only.run_once() == 1
        assert await webhook_only.run_once() == 1  # not blocked by the amqp leader
        await _add(session_maker)
        await _add(session_maker, sink="webhook")
        assert await both.run_once() == 0  # both lanes are led elsewhere
        assert not both.is_leader
        await amqp_only.close()
        assert await both.run_once() == 1  # took over amqp only
        assert await webhook_only.run_once() == 1
    finally:
        for r in (amqp_only, webhook_only, both):
            await r.close()


async def test_unroutable_message_is_counted_and_send_succeeds(rabbit: Rabbit) -> None:
    key = f"nobody.listens.{uuid.uuid4().hex}.v1"
    row = OutboxRow(
        id=1,
        message_id=uuid.uuid4(),
        aggregate_id=uuid.uuid4(),
        aggregate_seq=1,
        routing_key=key,
        body={"x": 1},
        headers={},
        sink="amqp",
        created_at=datetime.now(UTC),
    )
    # Dedicated exchange without bindings (other tests leave "#" queues on shopflow.events).
    conn = await aio_pika.connect(rabbit.url)
    ch = await conn.channel()
    await ch.declare_exchange("shopflow.unbound", aio_pika.ExchangeType.TOPIC, durable=True)
    await conn.close()
    sink = AmqpSink(rabbit.url, "shopflow.unbound", timeout=2, service="orders")
    try:
        await asyncio.wait_for(sink.send(row), timeout=10)  # must neither raise nor hang
        await asyncio.wait_for(sink.send(row), timeout=10)  # channel still usable afterwards
    finally:
        await sink.close()
    counter = metrics.OUTBOX_UNROUTABLE.labels(service="orders", routing_key=key)
    assert counter._value.get() == 2


async def test_relay_survives_db_errors_in_loop(
    session_maker: SM, pg_url: str, rabbit: Rabbit
) -> None:
    admin = create_async_engine(pg_url)
    admin_sm = async_sessionmaker(admin, expire_on_commit=False)
    relay = _relay(session_maker, rabbit)
    task = asyncio.create_task(relay.run())

    async def unpublished() -> int:
        async with admin_sm() as s:
            return int(
                (
                    await s.execute(text("SELECT count(*) FROM outbox WHERE published_at IS NULL"))
                ).scalar_one()
            )

    async def wait_drained() -> None:
        for _ in range(150):
            if await unpublished() == 0:
                return
            await asyncio.sleep(0.1)
        raise AssertionError("outbox not drained")

    try:
        await _add(admin_sm)
        await wait_drained()
        assert relay.is_leader
        # Kill every backend except ours and the relay's lock holder: the relay's pooled
        # session connections are now stale.
        async with admin.begin() as conn:
            await conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = current_database() AND pid <> pg_backend_pid() "
                    "AND pid NOT IN (SELECT pid FROM pg_locks WHERE locktype = 'advisory')"
                )
            )
        await asyncio.sleep(0.3)
        await _add(admin_sm)
        await wait_drained()
        assert not task.done()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await relay.close()
        await admin.dispose()


async def test_relayed_amqp_message_is_a_child_of_the_stored_trace(
    session_maker: SM, rabbit: Rabbit, queue: aio_pika.abc.AbstractQueue
) -> None:
    """Real aio-pika instrumentation: the published traceparent continues the stored trace."""
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    instrumentor = AioPikaInstrumentor()  # type: ignore[no-untyped-call]
    was_instrumented = instrumentor.is_instrumented_by_opentelemetry
    if was_instrumented:
        instrumentor.uninstrument()
    instrumentor.instrument(tracer_provider=provider)
    try:
        stored_trace, stored_span = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
        token = otel_context.attach(
            stored_context({"traceparent": f"00-{stored_trace}-{stored_span}-01"})
        )
        try:
            await _add(session_maker)  # add_event stores the request's traceparent
        finally:
            otel_context.detach(token)
        relay = _relay(session_maker, rabbit)
        try:
            assert await relay.run_once() == 1
        finally:
            await relay.close()
        message = None
        for _ in range(100):
            message = await queue.get(fail=False, no_ack=True)
            if message is not None:
                break
            await asyncio.sleep(0.1)
        assert message is not None
        header = message.headers["traceparent"]
        header = header.decode() if isinstance(header, bytes) else str(header)
        _, trace_id, span_id, _ = header.split("-")
        assert trace_id == stored_trace
        assert span_id != stored_span  # a new publish span, not the stored header passed through
        (send,) = [s for s in exporter.get_finished_spans() if s.kind == SpanKind.PRODUCER]
        assert format(send.context.span_id, "016x") == span_id
        assert send.parent is not None and format(send.parent.span_id, "016x") == stored_span
    finally:
        instrumentor.uninstrument()
        if was_instrumented:
            instrumentor.instrument()
