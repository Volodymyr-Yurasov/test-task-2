"""Event handlers for notifications.events.

Handlers run inside the consumer's transaction and savepoint and never commit. Dedup is
the inbox plus `notifications.message_id` UNIQUE with ON CONFLICT DO NOTHING. "Sending" is
a DB row plus a structured log line emitted only when the row was actually inserted.
"""

import uuid
from typing import Any

import structlog
from opentelemetry import trace
from shopflow_common.events.envelope import EventEnvelope
from shopflow_common.events.orders import OrderCancelledV1, OrderConfirmedV1, OrderCreatedV1
from shopflow_common.events.payments import PaymentRefundedV1
from shopflow_common.messaging.consumer import Handler
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session, SessionTransaction

from notifications import templates

log = structlog.get_logger("notifications")

_INSERT_NOTIFICATION = text(
    "INSERT INTO notifications (id, message_id, user_id, order_id, template, rendered) "
    "VALUES (:id, :message_id, :user_id, :order_id, CAST(:template AS notification_template), "
    ":rendered) ON CONFLICT (message_id) DO NOTHING RETURNING id"
)
_INSERT_OWNER = text(
    "INSERT INTO order_owners (order_id, user_id) VALUES (:order_id, :user_id) "
    "ON CONFLICT (order_id) DO NOTHING"
)
_OWNER = text("SELECT user_id FROM order_owners WHERE order_id = :order_id")


_PENDING = "notifications_pending_logs"


def _queue_log(session: AsyncSession, **fields: Any) -> None:
    """Defer a `notification_sent` line until the transaction really commits."""
    sync = session.sync_session
    tx = sync.get_nested_transaction() or sync.get_transaction()
    sync.info.setdefault(_PENDING, []).append((tx, fields))


@event.listens_for(Session, "after_commit")
def _emit_after_commit(session: Session) -> None:
    if session.in_nested_transaction():
        return  # a SAVEPOINT release also fires after_commit; wait for the real COMMIT
    for _tx, fields in session.info.pop(_PENDING, []):
        log.info("notification_sent", **fields)


@event.listens_for(Session, "after_soft_rollback")
def _discard_on_rollback(session: Session, previous: SessionTransaction) -> None:
    pending = session.info.get(_PENDING)
    if not pending:
        return
    if previous.parent is None:  # outermost rollback: everything goes
        session.info.pop(_PENDING, None)
        return

    # SAVEPOINT rollback: drop entries queued inside it (or inside nested children of it).
    def inside(tx: SessionTransaction | None) -> bool:
        while tx is not None:
            if tx is previous:
                return True
            tx = tx.parent
        return False

    session.info[_PENDING] = [e for e in pending if not inside(e[0])]


class UnknownOrderOwner(Exception):
    """payment.refunded arrived before its order.created: retryable (replayable via DLQ)."""


async def _notify(
    session: AsyncSession,
    envelope: EventEnvelope[Any],
    *,
    user_id: uuid.UUID,
    order_id: uuid.UUID,
    template: str,
    rendered: str,
) -> None:
    inserted = (
        await session.execute(
            _INSERT_NOTIFICATION,
            {
                "id": uuid.uuid4(),
                "message_id": envelope.message_id,
                "user_id": user_id,
                "order_id": order_id,
                "template": template,
                "rendered": rendered,
            },
        )
    ).first()
    if inserted is None:
        log.info("notification_duplicate", message_id=str(envelope.message_id))
        return
    ctx = trace.get_current_span().get_span_context()
    _queue_log(
        session,
        user_id=str(user_id),
        template=template,
        order_id=str(order_id),
        trace_id=format(ctx.trace_id, "032x") if ctx.is_valid else None,
    )


async def order_created(session: AsyncSession, envelope: EventEnvelope[Any]) -> None:
    p = OrderCreatedV1.model_validate(envelope.payload)
    await session.execute(_INSERT_OWNER, {"order_id": p.order_id, "user_id": p.user_id})


async def order_confirmed(session: AsyncSession, envelope: EventEnvelope[Any]) -> None:
    p = OrderConfirmedV1.model_validate(envelope.payload)
    await _notify(
        session,
        envelope,
        user_id=p.user_id,
        order_id=p.order_id,
        template="order_confirmed",
        rendered=templates.order_confirmed(p.order_id, p.total_cents),
    )


async def order_cancelled(session: AsyncSession, envelope: EventEnvelope[Any]) -> None:
    p = OrderCancelledV1.model_validate(envelope.payload)
    await _notify(
        session,
        envelope,
        user_id=p.user_id,
        order_id=p.order_id,
        template="order_cancelled",
        rendered=templates.order_cancelled(p.order_id, p.reason),
    )


async def payment_refunded(session: AsyncSession, envelope: EventEnvelope[Any]) -> None:
    p = PaymentRefundedV1.model_validate(envelope.payload)
    user_id = (await session.execute(_OWNER, {"order_id": p.order_id})).scalar_one_or_none()
    if user_id is None:
        raise UnknownOrderOwner(f"no owner recorded for order {p.order_id}")
    await _notify(
        session,
        envelope,
        user_id=user_id,
        order_id=p.order_id,
        template="payment_refunded",
        rendered=templates.payment_refunded(p.order_id, p.amount_cents),
    )


def handlers() -> dict[str, Handler]:
    return {
        "order.created.v1": order_created,
        "order.confirmed.v1": order_confirmed,
        "order.cancelled.v1": order_cancelled,
        "payment.refunded.v1": payment_refunded,
    }
