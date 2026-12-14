"""Plain-text, user-facing notification templates (no internal ids beyond the order id)."""


def money(cents: int) -> str:
    return f"{cents // 100}.{cents % 100:02d}"


def order_confirmed(order_id: object, total_cents: int) -> str:
    return (
        f"Your order {order_id} is confirmed. Total charged: {money(total_cents)}. "
        "Thank you for shopping with ShopFlow!"
    )


REASON_TEXT = {
    "insufficient_stock": "Some items are out of stock.",
    "payment_declined": "Your payment was declined.",
    "reservation_expired": "Your order took too long to complete.",
    "payment_timeout": "We could not confirm your payment in time.",
}
FALLBACK_REASON = "Something went wrong on our side."
# Only these codes mean no money was ever taken.
NOT_CHARGED = frozenset({"insufficient_stock", "payment_declined"})


def order_cancelled(order_id: object, reason: str) -> str:
    why = REASON_TEXT.get(reason, FALLBACK_REASON)
    money_note = (
        "You have not been charged."
        if reason in NOT_CHARGED
        else "Any amount charged will be refunded."
    )
    return f"Your order {order_id} was cancelled. {why} {money_note}"


def payment_refunded(order_id: object, amount_cents: int) -> str:
    return f"A refund of {money(amount_cents)} for your order {order_id} has been issued."
