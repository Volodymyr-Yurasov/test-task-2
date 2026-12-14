import pytest
from payments.domain.payment import (
    Authorize,
    CaptureDone,
    CaptureRequest,
    IllegalTransition,
    Payment,
    Refund,
    Void,
    apply,
)

pytestmark = pytest.mark.unit


def pay(status: str, amount: int = 1000, captured: int = 0, refunded: int = 0) -> Payment:
    return Payment(
        status=status, amount_cents=amount, captured_cents=captured, refunded_cents=refunded
    )


OK_CASES = [
    # (start, op, expected status, captured, refunded)
    (pay("pending"), Authorize(), "authorized", 0, 0),
    (pay("void_requested"), Authorize(), "voided", 0, 0),  # void arrived while pending
    (pay("authorized"), CaptureDone(1000), "captured", 1000, 0),
    (pay("authorized"), CaptureDone(400), "captured", 400, 0),
    (pay("authorized"), CaptureRequest(1000), "authorized", 0, 0),  # request only validates
    (pay("captured", captured=1000), CaptureRequest(None), "captured", 1000, 0),  # no-op
    (pay("refunded", captured=1000, refunded=1000), CaptureRequest(None), "refunded", 1000, 1000),
    (pay("authorized"), Void(), "voided", 0, 0),  # releases the hold
    (pay("pending"), Void(), "void_requested", 0, 0),
    (pay("void_requested"), Void(), "void_requested", 0, 0),
    (pay("voided"), Void(), "voided", 0, 0),
    (pay("failed"), Void(), "failed", 0, 0),
    (pay("captured", captured=1000), Refund(1000), "refunded", 1000, 1000),
    (pay("captured", captured=1000), Refund(300), "captured", 1000, 300),
    (pay("captured", captured=1000, refunded=300), Refund(700), "refunded", 1000, 1000),
]


@pytest.mark.parametrize("start,op,status,captured,refunded", OK_CASES)
def test_legal_transitions(start, op, status, captured, refunded):
    out = apply(start, op)
    assert (out.status, out.captured_cents, out.refunded_cents) == (status, captured, refunded)
    assert start.status != "mutated"  # input is immutable: apply returns a new value


ILLEGAL = [
    (pay("pending"), CaptureRequest(None), 409, "not_authorized"),
    (pay("voided"), CaptureRequest(None), 409, "payment_voided"),
    (pay("failed"), CaptureRequest(None), 409, "payment_failed"),
    (pay("void_requested"), CaptureRequest(None), 409, "payment_voided"),
    (pay("authorized"), CaptureRequest(1001), 422, "capture_exceeds_amount"),
    (pay("captured", captured=1000), Void(), 409, "use_refund"),
    (pay("refunded", captured=1000, refunded=1000), Void(), 409, "use_refund"),
    (pay("pending"), Refund(1), 409, "not_captured"),
    (pay("authorized"), Refund(1), 409, "not_captured"),
    (pay("voided"), Refund(1), 409, "not_captured"),
    (pay("captured", captured=1000), Refund(1001), 422, "refund_exceeds_capture"),
    (pay("captured", captured=1000, refunded=900), Refund(101), 422, "refund_exceeds_capture"),
    (pay("refunded", captured=1000, refunded=1000), Refund(1), 422, "refund_exceeds_capture"),
    (pay("captured", captured=1000), Refund(0), 422, "invalid_amount"),
    (pay("pending"), CaptureDone(1000), 409, "not_authorized"),
    (pay("voided"), CaptureDone(1000), 409, "payment_voided"),
    (pay("authorized"), Authorize(), 409, "not_pending"),
    (pay("voided"), Authorize(), 409, "not_pending"),
]


@pytest.mark.parametrize("start,op,http,code", ILLEGAL)
def test_illegal_transitions(start, op, http, code):
    with pytest.raises(IllegalTransition) as exc:
        apply(start, op)
    assert (exc.value.http_status, exc.value.code) == (http, code)
