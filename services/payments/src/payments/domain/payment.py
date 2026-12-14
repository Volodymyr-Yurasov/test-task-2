"""Payment state machine: a pure function from (payment, op) to the next payment.

Ops split into API-side requests (CaptureRequest, Void, Refund) and processor-side results
(Authorize, CaptureDone). Illegal moves raise IllegalTransition carrying the HTTP mapping.
A returned payment equal to the input is a legal no-op (idempotent re-request).
"""

from dataclasses import dataclass, replace

STATUSES = (
    "pending",
    "authorized",
    "failed",
    "void_requested",
    "voided",
    "captured",
    "refunded",
)


class IllegalTransition(Exception):
    def __init__(self, code: str, http_status: int = 409) -> None:
        super().__init__(code)
        self.code = code
        self.http_status = http_status


@dataclass(frozen=True)
class Payment:
    status: str
    amount_cents: int
    captured_cents: int = 0
    refunded_cents: int = 0


@dataclass(frozen=True)
class Authorize:
    """Processor finished authorizing (or honours a void that arrived while pending)."""


@dataclass(frozen=True)
class CaptureRequest:
    """API asks for a capture; `amount_cents=None` means the full amount."""

    amount_cents: int | None = None


@dataclass(frozen=True)
class CaptureDone:
    """Processor finished capturing `amount_cents`."""

    amount_cents: int


@dataclass(frozen=True)
class Void:
    pass


@dataclass(frozen=True)
class Refund:
    amount_cents: int


type Op = Authorize | CaptureRequest | CaptureDone | Void | Refund


def _capture_blocked(status: str) -> IllegalTransition:
    if status == "pending":
        return IllegalTransition("not_authorized")
    if status == "failed":
        return IllegalTransition("payment_failed")
    return IllegalTransition("payment_voided")  # voided / void_requested


def apply(payment: Payment, op: Op) -> Payment:
    s = payment.status
    match op:
        case Authorize():
            if s == "pending":
                return replace(payment, status="authorized")
            if s == "void_requested":
                return replace(payment, status="voided")
            raise IllegalTransition("not_pending")
        case CaptureRequest(amount_cents=amount):
            if s in ("captured", "refunded"):
                return payment  # single capture: no-op
            if s != "authorized":
                raise _capture_blocked(s)
            if amount is not None and not 0 < amount <= payment.amount_cents:
                raise IllegalTransition("capture_exceeds_amount", 422)
            return payment
        case CaptureDone(amount_cents=amount):
            if s != "authorized":
                raise _capture_blocked(s)
            return replace(payment, status="captured", captured_cents=amount)
        case Void():
            if s == "authorized":
                return replace(payment, status="voided")
            if s == "pending":
                return replace(payment, status="void_requested")
            if s in ("void_requested", "voided", "failed"):
                return payment
            raise IllegalTransition("use_refund")  # captured / refunded
        case Refund(amount_cents=amount):
            if s not in ("captured", "refunded"):
                raise IllegalTransition("not_captured")
            if amount <= 0:
                raise IllegalTransition("invalid_amount", 422)
            if amount > payment.captured_cents - payment.refunded_cents:
                raise IllegalTransition("refund_exceeds_capture", 422)
            refunded = payment.refunded_cents + amount
            status = "refunded" if refunded == payment.captured_cents else s
            return replace(payment, status=status, refunded_cents=refunded)
    raise TypeError(f"unknown op {op!r}")  # pragma: no cover
