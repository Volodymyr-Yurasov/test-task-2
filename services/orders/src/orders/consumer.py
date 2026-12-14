"""Event handlers for orders.events: reservation.expired.v1 -> ReservationExpired saga input."""

from typing import Any

import structlog
from shopflow_common.events.catalog import ReservationExpiredV1
from shopflow_common.events.envelope import EventEnvelope
from shopflow_common.messaging.consumer import Handler
from sqlalchemy.ext.asyncio import AsyncSession

from orders.domain.saga import ReservationExpired
from orders.runner import Clock, utcnow
from orders.saga_store import advance, lock_saga

log = structlog.get_logger("orders.consumer")


def reservation_expired_handler(clock: Clock = utcnow) -> Handler:
    async def handle(session: AsyncSession, envelope: EventEnvelope[Any]) -> None:
        payload = ReservationExpiredV1.model_validate(envelope.payload)
        row = await lock_saga(session, payload.order_id)
        if row is None:
            log.info("reservation_expired_unknown_order", order_id=str(payload.order_id))
            return
        # Runs inside the consumer's transaction (never commits). The domain ignores the event
        # unless the saga is still before a successful COMMIT; the runner executes whatever
        # compensation becomes due (next_run_at = now).
        await advance(
            session, row, ReservationExpired(reservation_id=payload.reservation_id), clock()
        )

    return handle


def handlers(clock: Clock = utcnow) -> dict[str, Handler]:
    return {"reservation.expired.v1": reservation_expired_handler(clock)}
