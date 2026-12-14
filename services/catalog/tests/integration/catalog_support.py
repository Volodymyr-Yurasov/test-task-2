"""Helpers shared by the catalog integration tests."""

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

import httpx
from catalog.main import create_app
from catalog.settings import Settings
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import FastAPI
from shopflow_common.auth import JwksVerifier
from shopflow_common.auth.testing import FakeJwksServer, generate_rsa_keypair, mint_token
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

KID = "test-kid"
CUSTOMER = {"lat": 50.45, "lon": 30.52}
RESERVE_SCOPES = ("catalog:reserve",)


class Tokens:
    def __init__(self) -> None:
        self.key: rsa.RSAPrivateKey = generate_rsa_keypair()
        self.jwks = FakeJwksServer((self.key.public_key(), KID))

    def service(self, *scopes: str, sub: str = "orders") -> str:
        return mint_token(self.key, KID, sub=sub, scopes=scopes, token_type="service")

    def user(self, *scopes: str, sub: str = "user-1") -> str:
        return mint_token(self.key, KID, sub=sub, scopes=scopes, token_type="user")

    def reserve(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.service(*RESERVE_SCOPES)}"}


@asynccontextmanager
async def running_app(settings: Settings, tokens: Tokens) -> AsyncIterator[FastAPI]:
    verifier = JwksVerifier(
        "http://identity/jwks", http_client=tokens.jwks.client(), min_refetch_interval=0
    )
    app = create_app(settings, verifier=verifier)
    async with app.router.lifespan_context(app):
        yield app


@dataclass
class World:
    products: dict[str, uuid.UUID] = field(default_factory=dict)
    warehouses: dict[str, uuid.UUID] = field(default_factory=dict)


async def seed_world(engine: AsyncEngine, stock: dict[tuple[str, str], int]) -> World:
    """Wipe the catalog tables and create products/warehouses used by `stock`.

    stock maps (product name, warehouse name) -> available. Warehouses: kyiv, lviv, odesa.
    """
    coords = {"kyiv": (50.45, 30.52), "lviv": (49.84, 24.03), "odesa": (46.48, 30.72)}
    world = World()
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "TRUNCATE reservation_items, reservations, stock, products, warehouses, "
                "outbox, outbox_aggregate_seq, idempotency_keys CASCADE"
            )
        )
        for name in sorted({w for _, w in stock}):
            wid = uuid.uuid4()
            world.warehouses[name] = wid
            lat, lon = coords[name]
            await conn.execute(
                text("INSERT INTO warehouses (id, name, lat, lon) VALUES (:i, :n, :a, :o)"),
                {"i": wid, "n": name, "a": lat, "o": lon},
            )
        for name in sorted({p for p, _ in stock}):
            pid = uuid.uuid4()
            world.products[name] = pid
            await conn.execute(
                text("INSERT INTO products (id, sku, name, price_cents) VALUES (:i, :s, :n, 1999)"),
                {"i": pid, "s": f"SKU-{name}", "n": name},
            )
        for (p, w), qty in stock.items():
            await conn.execute(
                text("INSERT INTO stock VALUES (:p, :w, :q, 0)"),
                {"p": world.products[p], "w": world.warehouses[w], "q": qty},
            )
    return world


def reserve_body(
    order_id: uuid.UUID | None = None, lines: list[tuple[uuid.UUID, int]] | None = None, **kw: Any
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "order_id": str(order_id or uuid.uuid4()),
        "lines": [{"product_id": str(p), "qty": q} for p, q in (lines or [])],
        "customer_location": CUSTOMER,
    }
    body.update(kw)
    return body


async def reserve(
    client: httpx.AsyncClient,
    tokens: Tokens,
    body: dict[str, Any],
    key: str | None = None,
) -> httpx.Response:
    headers = {**tokens.reserve(), "Idempotency-Key": key or str(uuid.uuid4())}
    return await client.post("/internal/reservations", json=body, headers=headers)


async def action(
    client: httpx.AsyncClient, tokens: Tokens, rid: str, verb: str, key: str | None = None
) -> httpx.Response:
    headers = {**tokens.reserve(), "Idempotency-Key": key or str(uuid.uuid4())}
    return await client.post(f"/internal/reservations/{rid}/{verb}", headers=headers)


async def stock_rows(engine: AsyncEngine) -> list[tuple[str, int, int]]:
    async with engine.connect() as conn:
        rows = await conn.execute(
            text(
                "SELECT w.name, s.available, s.reserved FROM stock s "
                "JOIN warehouses w ON w.id = s.warehouse_id ORDER BY w.name, s.product_id"
            )
        )
        return [(r[0], r[1], r[2]) for r in rows]
