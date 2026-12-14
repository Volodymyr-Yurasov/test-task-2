"""Public product reads: any user token, or a service token with catalog:read. No stock data."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel
from shopflow_common.auth import Claims
from shopflow_common.auth.deps import current_claims
from sqlalchemy import text

router = APIRouter(prefix="/products", tags=["products"])

MAX_IDS = 100


async def read_access(request: Request) -> Claims:
    claims = await current_claims(request)
    if claims.token_type != "user" and "catalog:read" not in claims.scopes:
        raise HTTPException(403, "insufficient_scope")
    return claims


Reader = Annotated[Claims, Depends(read_access)]


class ProductOut(BaseModel):
    id: UUID
    sku: str
    name: str
    price_cents: int


_COLUMNS = "id, sku, name, price_cents"


@router.get("", response_model=list[ProductOut])
async def list_products(
    request: Request, _: Reader, ids: Annotated[str, Query(min_length=1)]
) -> list[ProductOut]:
    parts = [p.strip() for p in ids.split(",") if p.strip()]
    if not parts or len(parts) > MAX_IDS:
        raise HTTPException(422, f"ids must contain 1 to {MAX_IDS} uuids")
    try:
        wanted = list(dict.fromkeys(UUID(p) for p in parts))
    except ValueError:
        raise HTTPException(422, "ids must be comma-separated uuids") from None
    async with request.app.state.sessions() as session:
        rows = await session.execute(
            text(f"SELECT {_COLUMNS} FROM products WHERE id = ANY(:ids) ORDER BY sku"),
            {"ids": wanted},
        )
        return [ProductOut(id=r[0], sku=r[1], name=r[2], price_cents=r[3]) for r in rows]


@router.get("/{product_id}", response_model=ProductOut)
async def get_product(product_id: UUID, request: Request, _: Reader) -> ProductOut:
    async with request.app.state.sessions() as session:
        row = (
            await session.execute(
                text(f"SELECT {_COLUMNS} FROM products WHERE id = :i"), {"i": product_id}
            )
        ).first()
    if row is None:
        raise HTTPException(404, "product_not_found")
    return ProductOut(id=row[0], sku=row[1], name=row[2], price_cents=row[3])
