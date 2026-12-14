"""Orders API: validation, ownership, callback auth/validation, admin endpoints."""

import time
import uuid

import httpx
import pytest
from orders.runner import SagaRunner
from orders_support import (
    Fake,
    Tokens,
    callback_body,
    drain,
    post_order,
    rows,
    scalar,
    send_callback,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

pytestmark = pytest.mark.integration

P1 = "00000000-0000-4000-8000-000000000001"
FREE = "00000000-0000-4000-8000-000000000003"
ALICE = "00000000-0000-4000-8000-0000000000a1"
BOB = "00000000-0000-4000-8000-0000000000b2"


@pytest.fixture(autouse=True)
def _prices(fake: Fake) -> None:
    fake.prices.update({P1: 1000, FREE: 0})


# ---------------------------------------------------------------- POST /orders


@pytest.mark.parametrize(
    "body",
    [
        {"lines": [], "location": {"lat": 1, "lon": 1}},
        {"lines": [{"product_id": P1, "qty": 0}], "location": {"lat": 1, "lon": 1}},
        {"lines": [{"product_id": P1, "qty": -1}], "location": {"lat": 1, "lon": 1}},
        {"lines": [{"product_id": "nope", "qty": 1}], "location": {"lat": 1, "lon": 1}},
        {"lines": [{"product_id": P1, "qty": 1}], "location": {"lat": 91, "lon": 1}},
        {
            "lines": [{"product_id": P1, "qty": 1}, {"product_id": P1, "qty": 2}],
            "location": {"lat": 1, "lon": 1},
        },
        {"lines": [{"product_id": P1, "qty": 1}]},
    ],
)
async def test_post_orders_rejects_invalid_body(
    client: httpx.AsyncClient, tokens: Tokens, engine: AsyncEngine, body: dict[str, object]
) -> None:
    headers = {**tokens.user(ALICE), "Idempotency-Key": str(uuid.uuid4())}
    resp = await client.post("/orders", json=body, headers=headers)
    assert resp.status_code == 422, resp.text
    assert await scalar(engine, "SELECT count(*) FROM orders") == 0


async def test_post_orders_rejects_zero_total_and_unknown_product(
    client: httpx.AsyncClient, tokens: Tokens, engine: AsyncEngine
) -> None:
    zero = await post_order(client, tokens, ALICE, [{"product_id": FREE, "qty": 3}])
    assert zero.status_code == 422
    assert zero.json()["detail"] == "order_total_must_be_positive"
    unknown_id = str(uuid.uuid4())
    unknown = await post_order(client, tokens, ALICE, [{"product_id": unknown_id, "qty": 1}])
    assert unknown.status_code == 422
    assert unknown.json() == {"detail": "unknown_product", "product_ids": [unknown_id]}
    assert await scalar(engine, "SELECT count(*) FROM sagas") == 0


async def test_post_orders_needs_user_token_and_key(
    client: httpx.AsyncClient, tokens: Tokens
) -> None:
    body = {"lines": [{"product_id": P1, "qty": 1}], "location": {"lat": 1, "lon": 1}}
    no_key = await client.post("/orders", json=body, headers=tokens.user(ALICE))
    assert no_key.status_code == 400
    service = await client.post(
        "/orders",
        json=body,
        headers={**tokens.service("orders:read"), "Idempotency-Key": "k"},
    )
    assert service.status_code == 403
    anonymous = await client.post("/orders", json=body, headers={"Idempotency-Key": "k"})
    assert anonymous.status_code == 401


async def test_post_orders_same_key_other_body_422_and_replay(
    client: httpx.AsyncClient, tokens: Tokens, engine: AsyncEngine
) -> None:
    lines = [{"product_id": P1, "qty": 1}]
    first = await post_order(client, tokens, ALICE, lines, key="k1")
    again = await post_order(client, tokens, ALICE, lines, key="k1")
    assert first.status_code == again.status_code == 202
    assert again.headers.get("Idempotent-Replayed") == "true"
    assert again.json() == first.json()
    other = await post_order(client, tokens, ALICE, [{"product_id": P1, "qty": 2}], key="k1")
    assert other.status_code == 422
    assert await scalar(engine, "SELECT count(*) FROM orders") == 1
    stored = await rows(engine, "SELECT total_cents, status::text AS s FROM orders")
    assert stored == [{"total_cents": 1000, "s": "PENDING"}]


async def test_catalog_down_returns_503(
    client: httpx.AsyncClient, tokens: Tokens, fake: Fake, engine: AsyncEngine
) -> None:
    fake.products_error = httpx.ConnectError("down")
    resp = await post_order(client, tokens, ALICE, [{"product_id": P1, "qty": 1}])
    assert resp.status_code == 503
    assert await scalar(engine, "SELECT count(*) FROM orders") == 0


# ---------------------------------------------------------------- GET /orders


async def test_get_order_ownership(
    client: httpx.AsyncClient, tokens: Tokens, runner: SagaRunner
) -> None:
    created = await post_order(client, tokens, ALICE, [{"product_id": P1, "qty": 1}])
    order_id = created.json()["order_id"]
    await drain(runner)

    own = await client.get(f"/orders/{order_id}", headers=tokens.user(ALICE))
    assert own.status_code == 200
    body = own.json()
    assert body["order"]["user_id"] == ALICE and body["order"]["total_cents"] == 1000
    assert body["saga"]["status"] == "RUNNING" and body["saga"]["step"] == "await_auth"
    assert [s["step"] for s in body["saga"]["steps"]] == ["reserve", "authorize"]

    other = await client.get(f"/orders/{order_id}", headers=tokens.user(BOB))
    assert other.status_code == 404
    missing = await client.get(f"/orders/{uuid.uuid4()}", headers=tokens.user(ALICE))
    assert missing.status_code == 404
    gateway = await client.get(f"/orders/{order_id}", headers=tokens.service("orders:read"))
    assert gateway.status_code == 200
    no_scope = await client.get(f"/orders/{order_id}", headers=tokens.service("catalog:read"))
    assert no_scope.status_code == 404


async def test_list_my_orders(client: httpx.AsyncClient, tokens: Tokens) -> None:
    await post_order(client, tokens, ALICE, [{"product_id": P1, "qty": 1}])
    await post_order(client, tokens, ALICE, [{"product_id": P1, "qty": 2}])
    await post_order(client, tokens, BOB, [{"product_id": P1, "qty": 3}])
    mine = await client.get("/orders", params={"mine": "true"}, headers=tokens.user(ALICE))
    assert mine.status_code == 200
    assert sorted(o["lines"][0]["qty"] for o in mine.json()) == [1, 2]
    by_user = await client.get(
        "/orders", params={"mine": "false", "user_id": BOB}, headers=tokens.service("orders:read")
    )
    assert [o["lines"][0]["qty"] for o in by_user.json()] == [3]
    denied = await client.get(
        "/orders", params={"mine": "false", "user_id": BOB}, headers=tokens.user(ALICE)
    )
    assert denied.status_code == 403


# ---------------------------------------------------------------- callback


async def _awaiting_order(client: httpx.AsyncClient, tokens: Tokens, runner: SagaRunner) -> str:
    created = await post_order(client, tokens, ALICE, [{"product_id": P1, "qty": 1}])
    await drain(runner)
    return str(created.json()["order_id"])


async def test_callback_timestamp_skew_401(
    client: httpx.AsyncClient, tokens: Tokens, runner: SagaRunner, engine: AsyncEngine
) -> None:
    order_id = await _awaiting_order(client, tokens, runner)
    body = callback_body(order_id, "authorized")
    # 330 s margin: int() truncation (up to 1 s) plus elapsed time before the check.
    old = await send_callback(client, tokens, body, ts=int(time.time()) - 330)
    assert old.status_code == 401
    future = await send_callback(client, tokens, body, ts=int(time.time()) + 330)
    assert future.status_code == 401
    ok = await send_callback(client, tokens, body, ts=int(time.time()) - 290)
    assert ok.status_code == 200
    assert await scalar(engine, "SELECT count(*) FROM processed_callbacks") == 1


async def test_callback_unknown_kind_422(
    client: httpx.AsyncClient, tokens: Tokens, runner: SagaRunner, engine: AsyncEngine
) -> None:
    order_id = await _awaiting_order(client, tokens, runner)
    resp = await send_callback(client, tokens, callback_body(order_id, "refunded_twice"))
    assert resp.status_code == 422
    garbage = await send_callback(client, tokens, b'{"not":"an envelope"}')
    assert garbage.status_code == 422
    assert await scalar(engine, "SELECT count(*) FROM processed_callbacks") == 0


async def test_callback_auth_and_unknown_order(
    client: httpx.AsyncClient, tokens: Tokens, engine: AsyncEngine
) -> None:
    body = callback_body(str(uuid.uuid4()), "authorized")
    no_token = await client.post("/internal/payments/callback", content=body)
    assert no_token.status_code == 401
    wrong_scope = await client.post(
        "/internal/payments/callback", content=body, headers=tokens.service("orders:read")
    )
    assert wrong_scope.status_code == 403
    unknown = await send_callback(client, tokens, body)
    assert unknown.status_code == 404
    # Rolled back: a later delivery (after the order exists) is not a "duplicate".
    assert await scalar(engine, "SELECT count(*) FROM processed_callbacks") == 0


# ---------------------------------------------------------------- admin


async def test_admin_sagas_requires_scope(client: httpx.AsyncClient, tokens: Tokens) -> None:
    assert (await client.get("/admin/sagas")).status_code == 401
    user = await client.get("/admin/sagas", headers=tokens.user(ALICE))
    assert user.status_code == 403
    retry = await client.post(
        f"/admin/sagas/{uuid.uuid4()}/retry", headers=tokens.service("orders:read")
    )
    assert retry.status_code == 403


async def test_admin_stuck_and_retry(
    client: httpx.AsyncClient, tokens: Tokens, runner: SagaRunner, engine: AsyncEngine
) -> None:
    admin = tokens.service("admin:saga", sub="ops")
    order_id = await _awaiting_order(client, tokens, runner)
    fresh = await client.get("/admin/sagas", params={"stuck": "true"}, headers=admin)
    assert fresh.status_code == 200 and fresh.json() == []

    async with engine.begin() as conn:
        await conn.execute(
            text("UPDATE sagas SET updated_at = now() - interval '6 minutes' WHERE order_id = :o"),
            {"o": order_id},
        )
    stuck = (await client.get("/admin/sagas", params={"stuck": "true"}, headers=admin)).json()
    assert [(s["order_id"], s["status"], s["step"]) for s in stuck] == [
        (order_id, "RUNNING", "await_auth")
    ]
    everything = (await client.get("/admin/sagas", headers=admin)).json()
    assert len(everything) == 1

    retried = await client.post(f"/admin/sagas/{order_id}/retry", headers=admin)
    assert retried.status_code == 200
    due = await scalar(
        engine, "SELECT next_run_at <= now() FROM sagas WHERE order_id = :o", o=order_id
    )
    assert due is True
    missing = await client.post(f"/admin/sagas/{uuid.uuid4()}/retry", headers=admin)
    assert missing.status_code == 404

    async with engine.begin() as conn:
        await conn.execute(
            text("UPDATE sagas SET status = 'COMPLETED' WHERE order_id = :o"), {"o": order_id}
        )
    terminal = await client.post(f"/admin/sagas/{order_id}/retry", headers=admin)
    assert terminal.status_code == 409
