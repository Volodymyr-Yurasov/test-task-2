"""Plain-text, user-facing notification templates (no internal ids beyond the order id)."""


def money(cents: int) -> str:
    return f"{cents // 100}.{cents % 100:02d}"


def order_confirmed(order_id: object, total_cents: int) -> str:
    return (
        f"Your order {order_id} is confirmed. Total charged: {money(total_cents)}. "
        "Thank you for shopping with ShopFlow!"
    )


def order_cancelled(order_id: object, reason: str) -> str:
    return f"Your order {order_id} was cancelled. Reason: {reason}. You have not been charged."


def payment_refunded(order_id: object, amount_cents: int) -> str:
    return f"A refund of {money(amount_cents)} for your order {order_id} has been issued."
