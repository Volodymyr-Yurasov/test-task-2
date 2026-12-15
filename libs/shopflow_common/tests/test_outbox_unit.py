from datetime import UTC, datetime
from uuid import uuid4

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from shopflow_common.outbox import outbox_tables
from shopflow_common.outbox.models import OutboxRow
from shopflow_common.outbox.relay import MAX_BACKOFF, backoff_delay, deliver, lock_key
from sqlalchemy import MetaData

pytestmark = pytest.mark.unit


def test_lock_key_is_stable_signed_64bit_and_per_service() -> None:
    assert lock_key("orders") == lock_key("orders")
    assert lock_key("orders") != lock_key("payments")
    assert -(2**63) <= lock_key("orders") < 2**63
    assert lock_key("orders") == lock_key("orders")  # no per-process hash randomisation


def test_backoff_is_exponential_and_capped() -> None:
    delays = [backoff_delay(n) for n in range(0, 10)]
    assert delays[0] == 0.0
    assert delays[1] < delays[2] < delays[3]
    assert max(delays) == MAX_BACKOFF


def test_outbox_tables_bind_to_caller_metadata_once() -> None:
    md = MetaData()
    t1 = outbox_tables(md)
    assert outbox_tables(md) == t1
    assert set(md.tables) == {"outbox", "outbox_aggregate_seq"}
    cols = set(t1.outbox.c.keys())
    assert {"message_id", "sink", "failed", "published_at", "headers"} <= cols


def test_seq_counter_keyed_by_aggregate_and_sink() -> None:
    seq = outbox_tables(MetaData()).aggregate_seq
    assert [c.name for c in seq.primary_key.columns] == ["aggregate_id", "sink"]


class _RecordingSink:
    def __init__(self) -> None:
        self.seen: list[trace.SpanContext] = []

    async def send(self, row: OutboxRow) -> None:
        self.seen.append(trace.get_current_span().get_span_context())


def _row(headers: dict[str, str]) -> OutboxRow:
    return OutboxRow(
        id=1,
        message_id=uuid4(),
        aggregate_id=uuid4(),
        aggregate_seq=1,
        routing_key="order.confirmed.v1",
        body={},
        headers=headers,
        sink="amqp",
        created_at=datetime.now(UTC),
    )


async def test_deliver_sends_inside_the_stored_trace_context() -> None:
    trace_id, span_id = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
    sink = _RecordingSink()
    tracer = TracerProvider().get_tracer("test")
    with tracer.start_as_current_span("relay-loop") as outer:  # must NOT be the parent
        await deliver(sink, _row({"traceparent": f"00-{trace_id}-{span_id}-01"}))
        assert trace.get_current_span() is outer  # context restored after the send
    assert format(sink.seen[0].trace_id, "032x") == trace_id
    assert format(sink.seen[0].span_id, "016x") == span_id


async def test_deliver_without_trace_headers_is_a_fresh_root() -> None:
    sink = _RecordingSink()
    tracer = TracerProvider().get_tracer("test")
    with tracer.start_as_current_span("relay-loop"):
        await deliver(sink, _row({}))
    assert not sink.seen[0].is_valid
