from uuid import UUID

from pydantic import BaseModel, ConfigDict


class _Event(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class OrderLineV1(_Event):
    product_id: UUID
    qty: int
    unit_price_cents: int


class OrderCreatedV1(_Event):
    order_id: UUID
    user_id: UUID
    lines: list[OrderLineV1]
    total_cents: int


class OrderConfirmedV1(_Event):
    order_id: UUID
    user_id: UUID
    total_cents: int
    reservation_id: UUID
    payment_id: UUID


class OrderCancelledV1(_Event):
    order_id: UUID
    user_id: UUID
    reason: str
