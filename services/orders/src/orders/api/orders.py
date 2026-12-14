"""Public orders API: POST /orders (user token + Idempotency-Key), GET /orders/{id}, GET /orders."""

import uuid
from datetime import datetime
from typing import Annotated, Any
from uuid import UUID

import httpx
import structlog
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, ConfigDict, Field, field_validator
from shopflow_common.auth import Claims
from shopflow_common.auth.deps import current_claims, require_user
from shopflow_common.events.orders import OrderCreatedV1, OrderLineV1
from shopflow_common.idempotency import (
    IdempotencyContext,
    IdempotencyStore,
    begin_result_to_response,
    idempotency_context,
)
from shopflow_common.outbox import add_event
from shopflow_common.outbox.writer import current_trace_headers
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from orders.db.models import OrderLineRow, OrderRow, SagaRow, SagaStepRow, idempotency
from orders.domain.saga import start_saga
from orders.saga_store import PRODUCER, dump_state, load_state

log = structlog.get_logger("orders.api")

router = APIRouter(prefix="/orders", tags=["orders"])
store = IdempotencyStore(idempotency)

MAX_LINES = 50
MAX_QTY = 1000

User = Annotated[Claims, Depends(require_user())]
Idem = Annotated[IdempotencyContext, Depends(idempotency_context)]


class LineIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product_id: UUID
    qty: int = Field(ge=1, le=MAX_QTY)


class LocationIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)


class OrderIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    lines: list[LineIn] = Field(min_length=1, max_length=MAX_LINES)
    location: LocationIn

    @field_validator("lines")
    @classmethod
    def _unique_products(cls, lines: list[LineIn]) -> list[LineIn]:
        ids = [line.product_id for line in lines]
        if len(ids) != len(set(ids)):
            raise ValueError("duplicate product_id lines are not allowed")
        return lines


def _user_id(claims: Claims) -> UUID:
    try:
        return UUID(claims.sub)
    except ValueError:
        raise HTTPException(403, "user_id_not_uuid") from None


async def _prices(request: Request, ids: list[UUID]) -> dict[UUID, int]:
    client: httpx.AsyncClient = request.app.state.catalog
    try:
        resp = await client.get("/products", params={"ids": ",".join(str(i) for i in ids)})
    except httpx.HTTPError:
        log.warning("catalog_price_fetch_failed", exc_info=True)
        raise HTTPException(503, "catalog_unavailable") from None
    if not resp.is_success:
        log.warning("catalog_price_fetch_status", status=resp.status_code)
        raise HTTPException(503, "catalog_unavailable")
    return {UUID(p["id"]): int(p["price_cents"]) for p in resp.json()}


@router.post("", status_code=202)
async def create_order(body: OrderIn, request: Request, claims: User, ctx: Idem) -> Response:
    user_id = _user_id(claims)
    prices = await _prices(request, [line.product_id for line in body.lines])
    unknown = [str(line.product_id) for line in body.lines if line.product_id not in prices]
    if unknown:
        return JSONResponse({"detail": "unknown_product", "product_ids": unknown}, 422)
    total = sum(prices[line.product_id] * line.qty for line in body.lines)
    if total <= 0:
        return JSONResponse({"detail": "order_total_must_be_positive"}, 422)

    now = request.app.state.clock()
    order_id = uuid.uuid4()
    async with request.app.state.sessions() as session:
        early = begin_result_to_response(
            await store.begin(session, claims.sub, ctx.key, ctx.request_hash)
        )
        if early is not None:
            await session.rollback()
            return early
        state, _ = start_saga(order_id, total, now)
        session.add(
            OrderRow(
                id=order_id,
                user_id=user_id,
                status="PENDING",
                total_cents=total,
                customer_lat=body.location.lat,
                customer_lon=body.location.lon,
            )
        )
        await session.flush()
        session.add_all(
            OrderLineRow(
                order_id=order_id,
                product_id=line.product_id,
                qty=line.qty,
                unit_price_cents=prices[line.product_id],
            )
            for line in body.lines
        )
        session.add(
            SagaRow(
                order_id=order_id,
                state=dump_state(state),
                status=state.status.name,
                step=state.step.value,
                next_run_at=now,
                traceparent=current_trace_headers().get("traceparent"),
            )
        )
        await session.flush()
        await add_event(
            session,
            "order.created",
            1,
            order_id,
            OrderCreatedV1(
                order_id=order_id,
                user_id=user_id,
                lines=[
                    OrderLineV1(
                        product_id=line.product_id,
                        qty=line.qty,
                        unit_price_cents=prices[line.product_id],
                    )
                    for line in body.lines
                ],
                total_cents=total,
            ),
            producer=PRODUCER,
        )
        result = {"order_id": str(order_id), "status": "PENDING"}
        await store.complete(session, claims.sub, ctx.key, 202, result)
        await session.commit()
    return JSONResponse(result, status_code=202)


def _iso(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat()


async def order_view(session: AsyncSession, order: OrderRow) -> dict[str, Any]:
    lines = (
        await session.execute(
            select(OrderLineRow)
            .where(OrderLineRow.order_id == order.id)
            .order_by(OrderLineRow.product_id)
        )
    ).scalars()
    return {
        "id": str(order.id),
        "user_id": str(order.user_id),
        "status": order.status,
        "cancel_reason": order.cancel_reason,
        "total_cents": order.total_cents,
        "location": {"lat": order.customer_lat, "lon": order.customer_lon},
        "lines": [
            {
                "product_id": str(line.product_id),
                "qty": line.qty,
                "unit_price_cents": line.unit_price_cents,
            }
            for line in lines
        ],
        "created_at": _iso(order.created_at),
    }


async def saga_view(session: AsyncSession, order_id: UUID) -> dict[str, Any] | None:
    saga = await session.get(SagaRow, order_id)
    if saga is None:
        return None
    state = load_state(saga.state)
    steps = (
        await session.execute(
            select(SagaStepRow).where(SagaStepRow.order_id == order_id).order_by(SagaStepRow.id)
        )
    ).scalars()
    return {
        "status": saga.status,
        "step": saga.step,
        "failure_reason": state.failure_reason,
        "reservation_id": None if state.reservation_id is None else str(state.reservation_id),
        "payment_id": None if state.payment_id is None else str(state.payment_id),
        "next_run_at": _iso(saga.next_run_at),
        "updated_at": _iso(saga.updated_at),
        "steps": [
            {
                "step": s.step,
                "outcome": s.outcome,
                "detail": s.detail,
                "started_at": _iso(s.started_at),
                "finished_at": _iso(s.finished_at),
            }
            for s in steps
        ],
    }


def _can_read(claims: Claims, order: OrderRow) -> bool:
    if "orders:read" in claims.scopes:
        return True
    return claims.token_type == "user" and claims.sub == str(order.user_id)


Reader = Annotated[Claims, Depends(current_claims)]


@router.get("/{order_id}")
async def get_order(order_id: UUID, request: Request, claims: Reader) -> dict[str, Any]:
    async with request.app.state.sessions() as session:
        order = await session.get(OrderRow, order_id)
        # Another user's order is reported as missing (no existence oracle).
        if order is None or not _can_read(claims, order):
            raise HTTPException(404, "order_not_found")
        return {
            "order": await order_view(session, order),
            "saga": await saga_view(session, order_id),
        }


@router.get("")
async def list_orders(
    request: Request,
    claims: Reader,
    mine: bool = True,
    user_id: UUID | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
) -> list[dict[str, Any]]:
    if mine or user_id is None:
        if claims.token_type != "user":
            raise HTTPException(403, "user_token_required")
        owner = _user_id(claims)
    else:
        if "orders:read" not in claims.scopes:
            raise HTTPException(403, "insufficient_scope")
        owner = user_id
    async with request.app.state.sessions() as session:
        orders = (
            await session.execute(
                select(OrderRow)
                .where(OrderRow.user_id == owner)
                .order_by(OrderRow.created_at.desc())
                .limit(limit)
            )
        ).scalars()
        return [await order_view(session, o) for o in orders]
