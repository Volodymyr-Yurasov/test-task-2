"""Helpers shared by the orders integration tests: tokens, clock, fake catalog/payments (respx)."""

import json
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import respx
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import FastAPI
from orders.domain.saga import Command, SagaState, Step
from orders.main import create_app
from orders.runner import SagaRunner
from orders.settings import Settings
from orders.steps import OrderData, StepExecutor, StepResult
from prometheus_client import REGISTRY
from shopflow_common.auth import JwksVerifier
from shopflow_common.auth.testing import FakeJwksServer, generate_rsa_keypair, mint_token
from shopflow_common.http import hmac
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

KID = "test-kid"
CATALOG = "http://catalog"
PAYMENTS = "http://payments"
HMAC_KEY = "test-hmac-key"
LOCATION = {"lat": 50.45, "lon": 30.52}


class Tokens:
    def __init__(self) -> None:
        self.key: rsa.RSAPrivateKey = generate_rsa_keypair()
        self.jwks = FakeJwksServer((self.key.public_key(), KID))

    def user(self, sub: str) -> dict[str, str]:
        tok = mint_token(self.key, KID, sub=sub, token_type="user")
        return {"Authorization": f"Bearer {tok}"}

    def service(self, *scopes: str, sub: str = "svc") -> dict[str, str]:
        tok = mint_token(self.key, KID, sub=sub, scopes=scopes, token_type="service")
        return {"Authorization": f"Bearer {tok}"}


class Clock:
    """Injectable clock: frozen until advanced."""

    def __init__(self, start: datetime | None = None) -> None:
        self.t = start or datetime.now(UTC)

    def __call__(self) -> datetime:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += timedelta(seconds=seconds)


@asynccontextmanager
async def running_app(settings: Settings, tokens: Tokens, clock: Clock) -> AsyncIterator[FastAPI]:
    verifier = JwksVerifier(
        "http://identity/jwks", http_client=tokens.jwks.client(), min_refetch_interval=0
    )
    catalog = httpx.AsyncClient(base_url=CATALOG)
    app = create_app(settings, verifier=verifier, catalog_client=catalog, clock=clock)
    async with app.router.lifespan_context(app):
        yield app
    await catalog.aclose()


# ---------------------------------------------------------------- fake downstreams


@dataclass
class Call:
    name: str
    key: str | None
    body: Any
    path: str


Override = Callable[[httpx.Request], httpx.Response | None]


@dataclass
class Fake:
    """Fake catalog + payments with Idempotency-Key replay (stores 2xx/4xx, not 5xx)."""

    prices: dict[str, int] = field(default_factory=dict)
    calls: list[Call] = field(default_factory=list)
    stored: dict[tuple[str, str], tuple[int, Any]] = field(default_factory=dict)
    reservations: dict[str, str] = field(default_factory=dict)
    payments: dict[str, dict[str, Any]] = field(default_factory=dict)
    overrides: dict[str, Override] = field(default_factory=dict)
    products_error: Exception | None = None

    def names(self) -> list[str]:
        return [c.name for c in self.calls]

    def _idempotent(
        self, name: str, request: httpx.Request, work: Callable[[], tuple[int, Any]]
    ) -> httpx.Response:
        key = request.headers.get("Idempotency-Key")
        body = json.loads(request.content) if request.content else None
        self.calls.append(Call(name, key, body, request.url.path))
        if name in self.overrides:
            resp = self.overrides[name](request)
            if resp is not None:
                return resp
        skey = (name, key or "")
        if key and skey in self.stored:
            status, stored = self.stored[skey]
            return httpx.Response(status, json=stored, headers={"Idempotent-Replayed": "true"})
        status, out = work()
        if key and status < 500:
            self.stored[skey] = (status, out)
        return httpx.Response(status, json=out)

    # catalog
    def _products(self, request: httpx.Request) -> httpx.Response:
        if self.products_error is not None:
            raise self.products_error
        ids = request.url.params.get("ids", "").split(",")
        return httpx.Response(
            200,
            json=[
                {"id": i, "sku": f"sku-{i[:4]}", "name": "p", "price_cents": self.prices[i]}
                for i in ids
                if i in self.prices
            ],
        )

    def _reserve(self, request: httpx.Request) -> httpx.Response:
        def work() -> tuple[int, Any]:
            rid = str(uuid.uuid4())
            self.reservations[rid] = "held"
            order_id = json.loads(request.content)["order_id"]
            return 201, {"reservation_id": rid, "order_id": order_id, "status": "held"}

        return self._idempotent("reserve", request, work)

    def _reservation_action(self, request: httpx.Request, rid: str, action: str) -> httpx.Response:
        target = {"commit": "committed", "release": "released", "return": "returned"}[action]

        def work() -> tuple[int, Any]:
            if rid not in self.reservations:
                return 404, {"detail": "reservation_not_found"}
            self.reservations[rid] = target
            return 200, {"reservation_id": rid, "status": target}

        return self._idempotent(action, request, work)

    # payments
    def _authorize(self, request: httpx.Request) -> httpx.Response:
        def work() -> tuple[int, Any]:
            body = json.loads(request.content)
            pid = str(uuid.uuid4())
            self.payments[pid] = {"order_id": body["order_id"], "status": "pending"}
            return 202, {"payment_id": pid, "order_id": body["order_id"], "status": "pending"}

        return self._idempotent("authorize", request, work)

    def _payment_op(self, request: httpx.Request, pid: str, op: str) -> httpx.Response:
        def work() -> tuple[int, Any]:
            if pid not in self.payments:
                return 404, {"detail": "payment_not_found"}
            self.payments[pid]["status"] = {"capture": "capturing", "refund": "refunded"}[op]
            return (202 if op == "capture" else 200), {"payment_id": pid, "status": "ok"}

        return self._idempotent(op, request, work)

    def _void(self, request: httpx.Request, oid: str) -> httpx.Response:
        def work() -> tuple[int, Any]:
            return 200, {"order_id": oid, "status": "voided"}

        return self._idempotent("void", request, work)

    def _lookup(self, request: httpx.Request) -> httpx.Response:
        oid = request.url.params.get("order_id")
        self.calls.append(Call("lookup", None, None, request.url.path))
        for pid, p in self.payments.items():
            if p["order_id"] == oid:
                return httpx.Response(200, json={"id": pid, "order_id": oid})
        return httpx.Response(404, json={"detail": "payment_not_found"})

    def install(self, router: respx.MockRouter) -> None:
        router.get(f"{CATALOG}/products").mock(side_effect=self._products)
        router.post(f"{CATALOG}/internal/reservations").mock(side_effect=self._reserve)
        router.post(
            url__regex=rf"{CATALOG}/internal/reservations/(?P<rid>[^/]+)/(?P<action>\w+)"
        ).mock(side_effect=self._reservation_action)
        router.post(f"{PAYMENTS}/payments/authorize").mock(side_effect=self._authorize)
        router.post(url__regex=rf"{PAYMENTS}/payments/by-order/(?P<oid>[^/]+)/void").mock(
            side_effect=self._void
        )
        router.post(
            url__regex=rf"{PAYMENTS}/payments/(?P<pid>[0-9a-f-]+)/(?P<op>capture|refund)"
        ).mock(side_effect=self._payment_op)
        router.get(f"{PAYMENTS}/payments").mock(side_effect=self._lookup)


def respond(status: int, body: Any = None) -> Override:
    return lambda _req: httpx.Response(status, json=body or {"detail": f"status_{status}"})


# ---------------------------------------------------------------- runner helpers


Hook = Callable[[Command, StepResult], Awaitable[None]]


class HookedExecutor(StepExecutor):
    """Runs ``hooks[step]`` after the HTTP call and before the runner persists the result."""

    def __init__(self, catalog: httpx.AsyncClient, payments: httpx.AsyncClient) -> None:
        super().__init__(catalog, payments)
        self.hooks: dict[Step, Hook] = {}

    async def execute(
        self, cmd: Command, state: SagaState, order: OrderData
    ) -> tuple[StepResult, dict[str, Any]]:
        result, detail = await super().execute(cmd, state, order)
        hook = self.hooks.pop(cmd.step, None)
        if hook is not None:
            await hook(cmd, result)
        return result, detail


def make_runner(sessions: Any, executor: StepExecutor, clock: Clock, owner: str) -> SagaRunner:
    return SagaRunner(sessions, executor, owner=owner, clock=clock, lease_seconds=60)


async def drain(runner: SagaRunner, max_rounds: int = 50) -> None:
    """Run until nothing is due at the current (frozen) time."""
    for _ in range(max_rounds):
        if await runner.run_once() == 0:
            return
    raise AssertionError("runner did not settle")


async def run_until_terminal(
    runner: SagaRunner, engine: AsyncEngine, order_id: str, clock: Clock, step: float = 1.0
) -> str:
    """Drain, advancing the clock while idle, until the saga is COMPLETED/CANCELLED."""
    for _ in range(200):
        await drain(runner)
        status = await scalar(
            engine, "SELECT status::text FROM sagas WHERE order_id = :o", o=order_id
        )
        if status in ("COMPLETED", "CANCELLED"):
            return str(status)
        clock.advance(step)
    raise AssertionError("saga did not terminate")


# ---------------------------------------------------------------- HTTP helpers


async def post_order(
    client: httpx.AsyncClient,
    tokens: Tokens,
    user: str,
    lines: list[dict[str, Any]],
    key: str | None = None,
    location: dict[str, float] | None = None,
) -> httpx.Response:
    headers = {**tokens.user(user), "Idempotency-Key": key or str(uuid.uuid4())}
    body = {"lines": lines, "location": location or LOCATION}
    return await client.post("/orders", json=body, headers=headers)


def callback_body(
    order_id: str,
    kind: str,
    payment_id: str | None = None,
    callback_id: str | None = None,
    amount: int = 1000,
) -> bytes:
    cid = callback_id or str(uuid.uuid4())
    envelope = {
        "message_id": cid,
        "type": "payment.callback",
        "version": 1,
        "aggregate_id": payment_id or str(uuid.uuid4()),
        "aggregate_seq": 1,
        "producer": "payments",
        "occurred_at": datetime.now(UTC).isoformat(),
        "payload": {
            "callback_id": cid,
            "payment_id": payment_id or str(uuid.uuid4()),
            "order_id": order_id,
            "kind": kind,
            "amount_cents": amount,
        },
    }
    return json.dumps(envelope, separators=(",", ":")).encode()


async def send_callback(
    client: httpx.AsyncClient,
    tokens: Tokens,
    body: bytes,
    *,
    ts: int | None = None,
    key: str = HMAC_KEY,
    signature: str | None = None,
) -> httpx.Response:
    stamp = int(time.time()) if ts is None else ts
    headers = {
        **tokens.service("orders:callback", sub="payments"),
        "Content-Type": "application/json",
        "X-Timestamp": str(stamp),
        "X-Signature": signature or hmac.sign(body, stamp, key.encode()),
    }
    return await client.post("/internal/payments/callback", content=body, headers=headers)


async def scalar(engine: AsyncEngine, sql: str, **params: Any) -> Any:
    async with engine.connect() as conn:
        return (await conn.execute(text(sql), params)).scalar_one()


async def rows(engine: AsyncEngine, sql: str, **params: Any) -> list[dict[str, Any]]:
    async with engine.connect() as conn:
        return [dict(r) for r in (await conn.execute(text(sql), params)).mappings()]


def metric(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0
