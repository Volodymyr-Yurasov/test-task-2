from uuid import UUID

from shopflow_common.events.orders import _Event


class PaymentRefundedV1(_Event):
    payment_id: UUID
    order_id: UUID
    amount_cents: int
