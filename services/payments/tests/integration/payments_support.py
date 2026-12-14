"""Helpers shared by the payments integration tests."""

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import FastAPI
from payments.main import create_app
from payments.settings import Settings
from shopflow_common.auth import JwksVerifier
from shopflow_common.auth.testing import FakeJwksServer, generate_rsa_keypair, mint_token
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

KID = "test-kid"


class Tokens:
    def __init__(self) -> None:
        self.key: rsa.RSAPrivateKey = generate_rsa_keypair()
        self.jwks = FakeJwksServer((self.key.public_key(), KID))

    def service(self, *scopes: str, sub: str = "orders") -> str:
        return mint_token(self.key, KID, sub=sub, scopes=scopes, token_type="service")

    def header(self, *scopes: str, sub: str = "orders") -> dict[str, str]:
        return {"Authorization": f"Bearer {self.service(*scopes, sub=sub)}"}

    def write(self) -> dict[str, str]:
        return self.header("payments:write")


@asynccontextmanager
async def running_app(settings: Settings, tokens: Tokens) -> AsyncIterator[FastAPI]:
    verifier = JwksVerifier(
        "http://identity/jwks", http_client=tokens.jwks.client(), min_refetch_interval=0
    )
    app = create_app(settings, verifier=verifier)
    async with app.router.lifespan_context(app):
        yield app


def key() -> dict[str, str]:
    return {"Idempotency-Key": str(uuid.uuid4())}


async def post(
    client: httpx.AsyncClient,
    tokens: Tokens,
    path: str,
    body: dict[str, Any] | None = None,
    idem: str | None = None,
) -> httpx.Response:
    headers = {**tokens.write(), "Idempotency-Key": idem or str(uuid.uuid4())}
    return await client.post(path, json=body, headers=headers)


async def authorize(
    client: httpx.AsyncClient,
    tokens: Tokens,
    order_id: uuid.UUID | None = None,
    amount: int = 1000,
    idem: str | None = None,
) -> httpx.Response:
    oid = order_id or uuid.uuid4()
    return await post(
        client, tokens, "/payments/authorize", {"order_id": str(oid), "amount_cents": amount}, idem
    )


async def scalar(engine: AsyncEngine, sql: str, **params: Any) -> Any:
    async with engine.connect() as conn:
        return (await conn.execute(text(sql), params)).scalar_one()


async def rows(engine: AsyncEngine, sql: str, **params: Any) -> list[dict[str, Any]]:
    async with engine.connect() as conn:
        return [dict(r) for r in (await conn.execute(text(sql), params)).mappings()]
