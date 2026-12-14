"""Service-to-service reservation API (scope catalog:reserve, Idempotency-Key required)."""

from collections.abc import Awaitable, Callable
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, ConfigDict, Field, field_validator
from shopflow_common.auth import Claims
from shopflow_common.auth.deps import require_scopes
from shopflow_common.idempotency import (
    IdempotencyContext,
    IdempotencyStore,
    begin_result_to_response,
    idempotency_context,
)
from sqlalchemy.ext.asyncio import AsyncSession

from catalog.db.models import idempotency
from catalog.domain import reservations
from catalog.domain.allocation import Line
from catalog.domain.geo import GeoPoint
from catalog.domain.reservations import Outcome

router = APIRouter(prefix="/internal/reservations", tags=["internal"])
store = IdempotencyStore(idempotency)

MAX_LINES = 50

ReserveClaims = Annotated[Claims, Depends(require_scopes("catalog:reserve"))]
Idem = Annotated[IdempotencyContext, Depends(idempotency_context)]


class LineIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product_id: UUID
    qty: int = Field(gt=0, le=1_000_000)


class LocationIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)


class ReserveIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    order_id: UUID
    lines: list[LineIn] = Field(min_length=1, max_length=MAX_LINES)
    customer_location: LocationIn

    @field_validator("lines")
    @classmethod
    def _unique_products(cls, lines: list[LineIn]) -> list[LineIn]:
        ids = [line.product_id for line in lines]
        if len(ids) != len(set(ids)):
            raise ValueError("duplicate product_id lines are not allowed")
        return lines


async def _idempotent(
    request: Request,
    claims: Claims,
    ctx: IdempotencyContext,
    work: Callable[[AsyncSession], Awaitable[Outcome]],
) -> Response:
    """begin + business write + complete in ONE transaction (see IdempotencyStore)."""
    async with request.app.state.sessions() as session:
        early = begin_result_to_response(
            await store.begin(session, claims.sub, ctx.key, ctx.request_hash)
        )
        if early is not None:
            await session.rollback()
            return early
        outcome = await work(session)
        if not outcome.keep:
            await session.rollback()
            return JSONResponse(outcome.body, status_code=outcome.status)
        await store.complete(session, claims.sub, ctx.key, outcome.status, outcome.body)
        await session.commit()
        return JSONResponse(outcome.body, status_code=outcome.status)


@router.post("")
async def create_reservation(
    body: ReserveIn, request: Request, claims: ReserveClaims, ctx: Idem
) -> Response:
    ttl = request.app.state.settings.reservation_ttl_seconds
    lines = [Line(line.product_id, line.qty) for line in body.lines]
    customer = GeoPoint(body.customer_location.lat, body.customer_location.lon)

    async def work(session: AsyncSession) -> Outcome:
        return await reservations.reserve(session, body.order_id, lines, customer, ttl)

    return await _idempotent(request, claims, ctx, work)


def _action(path: str, fn: Callable[[AsyncSession, UUID], Awaitable[Outcome]]) -> None:
    async def endpoint(
        reservation_id: UUID, request: Request, claims: ReserveClaims, ctx: Idem
    ) -> Response:
        async def work(session: AsyncSession) -> Outcome:
            return await fn(session, reservation_id)

        return await _idempotent(request, claims, ctx, work)

    router.add_api_route(f"/{{reservation_id}}/{path}", endpoint, methods=["POST"], name=path)


_action("commit", reservations.commit)
_action("release", reservations.release)
_action("return", reservations.return_)
