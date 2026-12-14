import uuid

import pytest
from notifications import templates

pytestmark = pytest.mark.unit

OID = uuid.UUID("11111111-1111-1111-1111-111111111111")


def test_order_confirmed_template() -> None:
    text = templates.order_confirmed(OID, 12345)
    assert text == (
        f"Your order {OID} is confirmed. Total charged: 123.45. "
        "Thank you for shopping with ShopFlow!"
    )


def test_order_cancelled_template_includes_reason() -> None:
    text = templates.order_cancelled(OID, "payment declined")
    assert (
        text
        == f"Your order {OID} was cancelled. Reason: payment declined. You have not been charged."
    )


def test_payment_refunded_template_includes_amount() -> None:
    text = templates.payment_refunded(OID, 505)
    assert text == f"A refund of 5.05 for your order {OID} has been issued."
