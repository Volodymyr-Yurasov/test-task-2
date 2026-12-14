"""Writing events into the outbox inside the caller's transaction."""

import json
from typing import Any
from uuid import UUID

from opentelemetry import propagate
from pydantic import BaseModel
from sqlalchemy import bindparam, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession

from shopflow_common.config import BaseServiceSettings
from shopflow_common.events import registry
from shopflow_common.events.envelope import EventEnvelope

_NEXT_SEQ = text(
    "INSERT INTO outbox_aggregate_seq (aggregate_id, sink, last_seq) "
    "VALUES (:aggregate_id, :sink, 1) "
    "ON CONFLICT (aggregate_id, sink) DO UPDATE "
    "SET last_seq = outbox_aggregate_seq.last_seq + 1 RETURNING last_seq"
)

_INSERT = text(
    "INSERT INTO outbox (message_id, aggregate_id, aggregate_seq, routing_key, body, headers, "
    "sink) VALUES (:message_id, :aggregate_id, :aggregate_seq, :routing_key, :body, :headers, "
    ":sink)"
).bindparams(bindparam("body", type_=JSONB), bindparam("headers", type_=JSONB))


def current_trace_headers() -> dict[str, str]:
    """W3C traceparent/tracestate of the current span (empty without an active span)."""
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return {k: v for k, v in carrier.items() if k in ("traceparent", "tracestate")}


async def add_event(
    session: AsyncSession,
    event_type: str,
    version: int,
    aggregate_id: UUID,
    payload: BaseModel,
    *,
    sink: str = "amqp",
    producer: str | None = None,
    message_id: UUID | None = None,
) -> EventEnvelope[Any]:
    """Append an event to the outbox in the caller's transaction (never commits).

    The per-(aggregate, sink) counter is bumped with an atomic upsert; its row lock is held until
    the caller's transaction ends, which keeps `aggregate_seq` gap-free per aggregate.
    `message_id` pins the envelope id (callbacks carry it as their callback_id).
    `producer` defaults to `BaseServiceSettings().service_name` (env SERVICE_NAME).
    """
    model = registry.EVENTS.get((event_type, version))
    if model is None:
        raise registry.UnknownEventError(f"unknown event type/version: {event_type!r} v{version}")
    seq = (
        await session.execute(_NEXT_SEQ, {"aggregate_id": aggregate_id, "sink": sink})
    ).scalar_one()
    extra: dict[str, Any] = {} if message_id is None else {"message_id": message_id}
    envelope = EventEnvelope[model](  # type: ignore[valid-type]
        type=event_type,
        version=version,
        aggregate_id=aggregate_id,
        aggregate_seq=seq,
        producer=producer or BaseServiceSettings().service_name,
        payload=payload,  # validated against the registered payload model
        **extra,
    )
    await session.execute(
        _INSERT,
        {
            "message_id": envelope.message_id,
            "aggregate_id": aggregate_id,
            "aggregate_seq": seq,
            "routing_key": registry.routing_key(event_type, version),
            "body": json.loads(envelope.model_dump_json()),
            "headers": current_trace_headers(),
            "sink": sink,
        },
    )
    return envelope
