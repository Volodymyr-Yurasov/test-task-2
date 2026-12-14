from typing import Literal
from uuid import UUID

from shopflow_common.events.orders import _Event


class PaymentRefundedV1(_Event):
    payment_id: UUID
    order_id: UUID
    amount_cents: int


class PaymentCallbackV1(_Event):
    """Asynchronous provider result, delivered to orders over the signed webhook.

    The envelope's message_id is the callback_id (orders dedups on it).
    """

    callback_id: UUID
    payment_id: UUID
    order_id: UUID
    kind: Literal["authorized", "captured", "failed", "voided"]
    amount_cents: int
