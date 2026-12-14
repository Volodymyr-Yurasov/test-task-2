"""Registry of known event types and parsing of incoming envelopes."""

import json
from typing import Any

from pydantic import BaseModel

from shopflow_common.events.catalog import ReservationExpiredV1
from shopflow_common.events.envelope import EventEnvelope
from shopflow_common.events.orders import (
    OrderCancelledV1,
    OrderConfirmedV1,
    OrderCreatedV1,
)
from shopflow_common.events.payments import PaymentCallbackV1, PaymentRefundedV1

EVENTS: dict[tuple[str, int], type[BaseModel]] = {
    ("order.created", 1): OrderCreatedV1,
    ("order.confirmed", 1): OrderConfirmedV1,
    ("order.cancelled", 1): OrderCancelledV1,
    ("reservation.expired", 1): ReservationExpiredV1,
    ("payment.refunded", 1): PaymentRefundedV1,
    ("payment.callback", 1): PaymentCallbackV1,
}


class UnknownEventError(ValueError):
    """Envelope carries a (type, version) that is not registered."""


def routing_key(type: str, version: int) -> str:
    return f"{type}.v{version}"


def parse_envelope(raw: bytes | dict[str, Any]) -> EventEnvelope[Any]:
    """Validate an incoming envelope and its payload by (type, version)."""
    data: Any = json.loads(raw) if isinstance(raw, bytes) else raw
    if not isinstance(data, dict):
        raise UnknownEventError("envelope must be a JSON object")
    key = (data.get("type"), data.get("version"))
    model = EVENTS.get(key)  # type: ignore[arg-type]
    if model is None:
        raise UnknownEventError(f"unknown event type/version: {key[0]!r} v{key[1]!r}")
    return EventEnvelope[model].model_validate(data)  # type: ignore[valid-type]
