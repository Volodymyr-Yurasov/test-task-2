"""Payments API. Writes need payments:write and an Idempotency-Key (one transaction)."""

from collections.abc import Awaitable, Callable
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, ConfigDict, Field
from shopflow_common.auth import Claims
from shopflow_common.auth.deps import current_claims, require_scopes
from shopflow_common.events.payments import PaymentRefundedV1
from shopflow_common.idempotency import (
    IdempotencyContext,
    IdempotencyStore,
    begin_result_to_response,
    idempotency_context,
)
from shopflow_common.outbox import add_event
from shopflow_common.outbox.writer import current_trace_headers
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from payments.api.chaos_gate import ChaosGate, Gate
from payments.db.models import PaymentOp, PaymentRow, idempotency
from payments.domain import payment as sm
from payments.domain.payment import IllegalTransition

router = APIRouter(prefix="/payments", tags=["payments"])
store = IdempotencyStore(idempotency)

Writer = Annotated[Claims, Depends(require_scopes("payments:write"))]
Idem = Annotated[IdempotencyContext, Depends(idempotency_context)]

Result = tuple[int, dict[str, Any]]


class NotFound(Exception):
    pass


class AuthorizeIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    order_id: UUID
    amount_cents: int = Field(gt=0, le=2_000_000_000)


class CaptureIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    amount_cents: int | None = Field(None, gt=0, le=2_000_000_000)


class RefundIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    amount_cents: int = Field(gt=0, le=2_000_000_000)


def _view(p: PaymentRow) -> dict[str, Any]:
    return {
        "id": str(p.id),
        "order_id": str(p.order_id),
        "amount_cents": p.amount_cents,
        "captured_cents": p.captured_cents,
        "refunded_cents": p.refunded_cents,
        "status": p.status,
    }


def _ack(p: PaymentRow) -> dict[str, Any]:
    return {"payment_id": str(p.id), "order_id": str(p.order_id), "status": p.status}


def _model(p: PaymentRow) -> sm.Payment:
    return sm.Payment(p.status, p.amount_cents, p.captured_cents, p.refunded_cents)


def _store(p: PaymentRow, new: sm.Payment) -> None:
    p.status, p.captured_cents, p.refunded_cents = (
        new.status,
        new.captured_cents,
        new.refunded_cents,
    )
    p.updated_at = func.now()


async def _locked(session: AsyncSession, payment_id: UUID) -> PaymentRow:
    row = (
        await session.execute(
            select(PaymentRow).where(PaymentRow.id == payment_id).with_for_update()
        )
    ).scalar_one_or_none()
    if row is None:
        raise NotFound
    return row


async def _locked_by_order(session: AsyncSession, order_id: UUID) -> PaymentRow | None:
    return (
        await session.execute(
            select(PaymentRow).where(PaymentRow.order_id == order_id).with_for_update()
        )
    ).scalar_one_or_none()


def _record_op(
    session: AsyncSession, payment_id: UUID, op: str, amount: int, state: str = "pending"
) -> None:
    session.add(
        PaymentOp(
            payment_id=payment_id,
            op=op,
            amount_cents=amount,
            state=state,
            processed_at=func.now() if state != "pending" else None,
            traceparent=current_trace_headers().get("traceparent"),
        )
    )


async def _idempotent(
    request: Request,
    claims: Claims,
    ctx: IdempotencyContext,
    gate: ChaosGate,
    work: Callable[[AsyncSession], Awaitable[Result]],
) -> Response:
    """begin + business write + complete in ONE transaction, then the post-commit chaos."""
    async with request.app.state.sessions() as session:
        early = begin_result_to_response(
            await store.begin(session, claims.sub, ctx.key, ctx.request_hash)
        )
        if early is not None:
            await session.rollback()
            return early
        try:
            status, body = await work(session)
        except IllegalTransition as exc:
            await session.rollback()  # not stored: a retry re-evaluates the (changed) state
            return JSONResponse({"detail": exc.code}, status_code=exc.http_status)
        except NotFound:
            await session.rollback()
            return JSONResponse({"detail": "payment_not_found"}, status_code=404)
        await store.complete(session, claims.sub, ctx.key, status, body)
        await session.commit()
    await gate.after_commit()
    return JSONResponse(body, status_code=status)


@router.post("/authorize")
async def authorize(
    body: AuthorizeIn, request: Request, claims: Writer, ctx: Idem, gate: Gate
) -> Response:
    if gate.config.fail_authorize:
        raise HTTPException(500, "chaos_fail_authorize")  # nothing stored, not even the key

    async def work(session: AsyncSession) -> Result:
        new_id = (
            await session.execute(
                insert(PaymentRow)
                .values(order_id=body.order_id, amount_cents=body.amount_cents, status="pending")
                .on_conflict_do_nothing(index_elements=[PaymentRow.order_id])
                .returning(PaymentRow.id)
            )
        ).scalar_one_or_none()
        if new_id is not None:
            _record_op(session, new_id, "authorize", body.amount_cents)
            row = await _locked(session, new_id)
            return 202, _ack(row)
        existing = await _locked_by_order(session, body.order_id)
        assert existing is not None
        # Idempotent by order: report whatever the payment is now (a voided tombstone is final).
        return (202 if existing.status == "pending" else 200), _ack(existing)

    return await _idempotent(request, claims, ctx, gate, work)


@router.post("/{payment_id}/capture")
async def capture(
    payment_id: UUID,
    request: Request,
    claims: Writer,
    ctx: Idem,
    gate: Gate,
    body: CaptureIn | None = None,
) -> Response:
    amount = body.amount_cents if body else None

    async def work(session: AsyncSession) -> Result:
        row = await _locked(session, payment_id)
        sm.apply(_model(row), sm.CaptureRequest(amount))
        if row.status != "authorized":
            return 200, _ack(row)  # already captured/refunded: single capture, no-op
        pending = (
            await session.execute(
                select(PaymentOp.id).where(
                    PaymentOp.payment_id == row.id,
                    PaymentOp.op == "capture",
                    PaymentOp.state == "pending",
                )
            )
        ).first()
        if pending is None:
            _record_op(session, row.id, "capture", amount or row.amount_cents)
        return 202, _ack(row)

    return await _idempotent(request, claims, ctx, gate, work)


def _void_row(session: AsyncSession, row: PaymentRow) -> Result:
    new = sm.apply(_model(row), sm.Void())
    if new.status != row.status:
        _store(row, new)
        _record_op(session, row.id, "void", 0, "done")
    return 200, _ack(row)


@router.post("/{payment_id}/void")
async def void(
    payment_id: UUID, request: Request, claims: Writer, ctx: Idem, gate: Gate
) -> Response:
    async def work(session: AsyncSession) -> Result:
        return _void_row(session, await _locked(session, payment_id))

    return await _idempotent(request, claims, ctx, gate, work)


@router.post("/by-order/{order_id}/void")
async def void_by_order(
    order_id: UUID, request: Request, claims: Writer, ctx: Idem, gate: Gate
) -> Response:
    """Compensation when the caller never learned the payment id (e.g. authorize timed out).

    No payment yet: store a voided tombstone so a later authorize for the order charges nothing.
    """

    async def work(session: AsyncSession) -> Result:
        new_id = (
            await session.execute(
                insert(PaymentRow)
                .values(order_id=order_id, amount_cents=0, status="voided")
                .on_conflict_do_nothing(index_elements=[PaymentRow.order_id])
                .returning(PaymentRow.id)
            )
        ).scalar_one_or_none()
        row = await _locked_by_order(session, order_id)
        assert row is not None
        if new_id is not None:
            return 200, _ack(row)
        return _void_row(session, row)

    return await _idempotent(request, claims, ctx, gate, work)


@router.post("/{payment_id}/refund")
async def refund(
    payment_id: UUID, body: RefundIn, request: Request, claims: Writer, ctx: Idem, gate: Gate
) -> Response:
    async def work(session: AsyncSession) -> Result:
        row = await _locked(session, payment_id)
        _store(row, sm.apply(_model(row), sm.Refund(body.amount_cents)))
        _record_op(session, row.id, "refund", body.amount_cents, "done")
        await add_event(
            session,
            "payment.refunded",
            1,
            row.order_id,
            PaymentRefundedV1(
                payment_id=row.id, order_id=row.order_id, amount_cents=body.amount_cents
            ),
            producer=request.app.state.settings.service_name,
        )
        return 200, {**_ack(row), "refunded_cents": row.refunded_cents}

    return await _idempotent(request, claims, ctx, gate, work)


async def read_claims(request: Request) -> Claims:
    claims = await current_claims(request)
    if not claims.scopes & {"payments:read", "payments:write"}:
        raise HTTPException(403, "insufficient_scope")
    return claims


Reader = Annotated[Claims, Depends(read_claims)]


@router.get("")
async def by_order(request: Request, _: Reader, order_id: UUID) -> dict[str, Any]:
    async with request.app.state.sessions() as session:
        row = (
            await session.execute(select(PaymentRow).where(PaymentRow.order_id == order_id))
        ).scalar_one_or_none()
    if row is None:
        raise HTTPException(404, "payment_not_found")
    return _view(row)


@router.get("/{payment_id}")
async def get_payment(payment_id: UUID, request: Request, _: Reader) -> dict[str, Any]:
    async with request.app.state.sessions() as session:
        row = await session.get(PaymentRow, payment_id)
    if row is None:
        raise HTTPException(404, "payment_not_found")
    return _view(row)
