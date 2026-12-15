"""The simulated payment provider: applies pending authorize/capture ops and emits callbacks."""

import asyncio
import random
from uuid import UUID, uuid4

import structlog
from opentelemetry import propagate, trace
from shopflow_common.events.payments import PaymentCallbackV1
from shopflow_common.outbox import add_event
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments.chaos_store import ChaosStore
from payments.db.models import PaymentOp, PaymentRow
from payments.domain import payment as sm
from payments.domain.chaos import sample_latency_ms
from payments.domain.payment import IllegalTransition

log = structlog.get_logger("payments.processor")
tracer = trace.get_tracer("payments.processor")


async def _emit(
    session: AsyncSession, row: PaymentRow, kind: str, amount: int, producer: str
) -> None:
    # The callback_id inside the payload is the envelope's message_id (orders dedups on it).
    envelope_id = uuid4()
    await add_event(
        session,
        "payment.callback",
        1,
        row.order_id,
        PaymentCallbackV1(
            callback_id=envelope_id,
            payment_id=row.id,
            order_id=row.order_id,
            kind=kind,  # type: ignore[arg-type]
            amount_cents=amount,
        ),
        sink="webhook",
        producer=producer,
        message_id=envelope_id,
    )


async def process_op(
    sessions: async_sessionmaker[AsyncSession], op_id: UUID, producer: str
) -> bool:
    """Re-lock one pending op and apply it. False if another worker already took it."""
    async with sessions() as session, session.begin():
        op = (
            await session.execute(
                select(PaymentOp)
                .where(PaymentOp.id == op_id, PaymentOp.state == "pending")
                .with_for_update(skip_locked=True)
            )
        ).scalar_one_or_none()
        if op is None:
            return False
        # Resume the trace of the request that queued the op: the callback row emitted below
        # captures this context, so the webhook and orders' handling of it join that trace.
        parent = propagate.extract({"traceparent": op.traceparent} if op.traceparent else {})
        with tracer.start_as_current_span(f"provider {op.op}", context=parent):
            await _apply(session, op, producer)
        return True


async def _apply(session: AsyncSession, op: PaymentOp, producer: str) -> None:
    row = (
        await session.execute(
            select(PaymentRow).where(PaymentRow.id == op.payment_id).with_for_update()
        )
    ).scalar_one()
    current = sm.Payment(row.status, row.amount_cents, row.captured_cents, row.refunded_cents)
    try:
        if op.op == "authorize":
            new = sm.apply(current, sm.Authorize())
            kind = "voided" if new.status == "voided" else "authorized"
            amount = row.amount_cents
        else:
            new = sm.apply(current, sm.CaptureDone(op.amount_cents))
            kind, amount = "captured", op.amount_cents
        row.status, row.captured_cents = new.status, new.captured_cents
        op.state = "done"
    except IllegalTransition as exc:
        # e.g. the payment was voided between the capture request and the processor.
        log.warning("op_illegal", op=op.op, payment=str(row.id), status=row.status, code=exc.code)
        op.state = "failed"
        kind, amount = "failed", op.amount_cents
    row.updated_at = func.now()
    op.processed_at = func.now()
    await _emit(session, row, kind, amount, producer)


async def process_batch(
    sessions: async_sessionmaker[AsyncSession],
    chaos: ChaosStore,
    rng: random.Random,
    *,
    batch: int,
    producer: str = "payments",
) -> int:
    """Pick pending ops, wait the chaos "provider latency" outside any transaction, then apply.

    Candidates are selected without holding locks; process_op re-locks each one with
    SKIP LOCKED, so several workers never double-apply an op.
    """
    async with sessions() as session:
        ids = (
            (
                await session.execute(
                    select(PaymentOp.id)
                    .where(PaymentOp.state == "pending", PaymentOp.op.in_(("authorize", "capture")))
                    .order_by(PaymentOp.created_at)
                    .limit(batch)
                )
            )
            .scalars()
            .all()
        )
    if not ids:
        return 0
    cfg = await chaos.get()

    async def one(op_id: UUID) -> bool:
        await asyncio.sleep(sample_latency_ms(cfg, rng) / 1000)
        return await process_op(sessions, op_id, producer)

    results = await asyncio.gather(*(one(i) for i in ids), return_exceptions=True)
    for r in results:
        if isinstance(r, BaseException):
            log.error("op_failed", exc_info=r)
    return sum(1 for r in results if r is True)


async def processor_loop(
    sessions: async_sessionmaker[AsyncSession],
    chaos: ChaosStore,
    rng: random.Random,
    *,
    batch: int,
    poll: float,
) -> None:
    while True:
        try:
            n = await process_batch(sessions, chaos, rng, batch=batch)
        except Exception:  # noqa: BLE001 - never let one failure kill the loop
            log.error("processor_iteration_failed", exc_info=True)
            n = 0
        if n == 0:
            await asyncio.sleep(poll)
