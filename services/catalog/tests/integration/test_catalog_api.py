import asyncio
import uuid
from datetime import UTC, datetime

import httpx
import pytest
from catalog.domain.reservations import expire_due
from catalog.worker import sweep_pass
from catalog_support import (
    CUSTOMER,
    action,
    reserve,
    reserve_body,
    running_app,
    seed_world,
    stock_rows,
)
from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

pytestmark = pytest.mark.integration


async def scalar(engine: AsyncEngine, sql: str, **params):
    async with engine.connect() as conn:
        return (await conn.execute(text(sql), params)).scalar_one()


async def test_200_parallel_reservations_stock_50(client, tokens, engine):
    world = await seed_world(engine, {("p", "kyiv"): 30, ("p", "lviv"): 20})
    pid = world.products["p"]

    async def one() -> int:
        r = await reserve(client, tokens, reserve_body(lines=[(pid, 1)]))
        return r.status_code

    codes = await asyncio.gather(*(one() for _ in range(200)))
    assert codes.count(201) == 50
    assert codes.count(409) == 150
    rows = await stock_rows(engine)
    assert sum(r[1] for r in rows) == 0
    assert sum(r[2] for r in rows) == 50
    assert all(r[1] >= 0 and r[2] >= 0 for r in rows)
    assert await scalar(engine, "SELECT count(*) FROM reservations") == 50


async def test_reserve_201_shape_and_allocation(client, tokens, engine):
    world = await seed_world(engine, {("p", "kyiv"): 3, ("p", "lviv"): 10})
    pid = world.products["p"]
    r = await reserve(client, tokens, reserve_body(lines=[(pid, 5)]))
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["status"] == "held"
    assert {i["warehouse_id"]: i["qty"] for i in body["items"]} == {
        str(world.warehouses["kyiv"]): 3,
        str(world.warehouses["lviv"]): 2,
    }
    assert set(body) == {"reservation_id", "order_id", "status", "expires_at", "items"}
    left = (datetime.fromisoformat(body["expires_at"]) - datetime.now(UTC)).total_seconds()
    assert 800 < left <= 900


async def test_reservation_ttl_is_a_setting(settings, tokens, engine):
    world = await seed_world(engine, {("p", "kyiv"): 3})
    async with running_app(
        settings.model_copy(update={"reservation_ttl_seconds": 60}), tokens
    ) as a:
        transport = httpx.ASGITransport(app=a)
        async with httpx.AsyncClient(transport=transport, base_url="http://catalog") as c:
            r = await reserve(c, tokens, reserve_body(lines=[(world.products["p"], 1)]))
    left = (datetime.fromisoformat(r.json()["expires_at"]) - datetime.now(UTC)).total_seconds()
    assert 50 < left <= 60


async def test_reserve_insufficient_total_leaves_no_rows(client, tokens, engine):
    world = await seed_world(engine, {("a", "kyiv"): 5, ("b", "kyiv"): 1, ("b", "lviv"): 1})
    lines = [(world.products["a"], 2), (world.products["b"], 3)]
    r = await reserve(client, tokens, reserve_body(lines=lines))
    assert r.status_code == 409
    assert r.json() == {
        "detail": "insufficient_stock",
        "product_ids": [str(world.products["b"])],
    }
    assert await scalar(engine, "SELECT count(*) FROM reservations") == 0
    assert await scalar(engine, "SELECT count(*) FROM reservation_items") == 0
    assert await scalar(engine, "SELECT sum(reserved) FROM stock") == 0
    assert await scalar(engine, "SELECT sum(available) FROM stock") == 7


async def test_insufficient_stock_409_is_stored_and_replayed(client, tokens, engine):
    world = await seed_world(engine, {("a", "kyiv"): 1})
    body = reserve_body(lines=[(world.products["a"], 2)])
    first = await reserve(client, tokens, body, key="k1")
    second = await reserve(client, tokens, body, key="k1")
    assert first.status_code == second.status_code == 409
    assert second.json() == first.json()
    assert second.headers["Idempotent-Replayed"] == "true"


async def test_reserve_idempotent_replay(client, tokens, engine):
    world = await seed_world(engine, {("a", "kyiv"): 10})
    body = reserve_body(lines=[(world.products["a"], 4)])
    first = await reserve(client, tokens, body, key="same")
    second = await reserve(client, tokens, body, key="same")
    assert first.status_code == second.status_code == 201
    assert second.json() == first.json()
    assert await stock_rows(engine) == [("kyiv", 6, 4)]
    assert await scalar(engine, "SELECT count(*) FROM reservations") == 1
    changed = reserve_body(order_id=uuid.UUID(body["order_id"]), lines=[(world.products["a"], 5)])
    assert (await reserve(client, tokens, changed, key="same")).status_code == 422


async def test_same_order_different_key_409(client, tokens, engine):
    world = await seed_world(engine, {("a", "kyiv"): 10})
    body = reserve_body(lines=[(world.products["a"], 1)])
    assert (await reserve(client, tokens, body)).status_code == 201
    r = await reserve(client, tokens, body)
    assert r.status_code == 409 and r.json()["detail"] == "reservation_exists"
    assert await stock_rows(engine) == [("kyiv", 9, 1)]


async def test_idempotency_key_required(client, tokens, engine):
    world = await seed_world(engine, {("a", "kyiv"): 10})
    r = await client.post(
        "/internal/reservations",
        json=reserve_body(lines=[(world.products["a"], 1)]),
        headers=tokens.reserve(),
    )
    assert r.status_code == 400


async def test_commit_then_return_flow_and_noops(client, tokens, engine):
    world = await seed_world(engine, {("a", "kyiv"): 10})
    rid = (await reserve(client, tokens, reserve_body(lines=[(world.products["a"], 4)]))).json()[
        "reservation_id"
    ]
    r = await action(client, tokens, rid, "return")
    assert r.status_code == 409  # held -> return not allowed
    r = await action(client, tokens, rid, "commit")
    assert r.status_code == 200 and r.json()["status"] == "committed"
    assert await stock_rows(engine) == [("kyiv", 6, 0)]
    assert (await action(client, tokens, rid, "release")).status_code == 409
    r = await action(client, tokens, rid, "return")
    assert r.status_code == 200 and r.json()["status"] == "returned"
    assert await stock_rows(engine) == [("kyiv", 10, 0)]
    # a second return with a NEW key is a no-op, stock unchanged
    again = await action(client, tokens, rid, "return")
    assert again.status_code == 200 and again.json()["status"] == "returned"
    assert await stock_rows(engine) == [("kyiv", 10, 0)]


async def test_release_and_return_idempotent_noops(client, tokens, engine):
    world = await seed_world(engine, {("a", "kyiv"): 10})
    rid = (await reserve(client, tokens, reserve_body(lines=[(world.products["a"], 4)]))).json()[
        "reservation_id"
    ]
    first = await action(client, tokens, rid, "release", key="r1")
    assert first.status_code == 200 and first.json()["status"] == "released"
    assert await stock_rows(engine) == [("kyiv", 10, 0)]
    replay = await action(client, tokens, rid, "release", key="r1")
    other_key = await action(client, tokens, rid, "release", key="r2")
    assert replay.json() == first.json()
    assert other_key.status_code == 200 and other_key.json()["status"] == "released"
    assert await stock_rows(engine) == [("kyiv", 10, 0)]
    # commit after release is refused
    assert (await action(client, tokens, rid, "commit")).status_code == 409


async def test_unknown_reservation_404(client, tokens, engine):
    await seed_world(engine, {("a", "kyiv"): 1})
    r = await action(client, tokens, str(uuid.uuid4()), "commit")
    assert r.status_code == 404


async def expire_now(engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        await conn.execute(text("UPDATE reservations SET expires_at = now() - interval '1 second'"))


async def test_commit_after_expiry_409(client, tokens, engine, app: FastAPI):
    world = await seed_world(engine, {("a", "kyiv"): 10})
    rid = (await reserve(client, tokens, reserve_body(lines=[(world.products["a"], 4)]))).json()[
        "reservation_id"
    ]
    await expire_now(engine)
    assert await expire_due(app.state.sessions, 100) == 1
    r = await action(client, tokens, rid, "commit")
    assert r.status_code == 409
    assert await stock_rows(engine) == [("kyiv", 10, 0)]


async def test_commit_expired_but_unswept_expires_and_emits_event(client, tokens, engine):
    world = await seed_world(engine, {("a", "kyiv"): 10})
    body = reserve_body(lines=[(world.products["a"], 4)])
    rid = (await reserve(client, tokens, body)).json()["reservation_id"]
    await expire_now(engine)
    r = await action(client, tokens, rid, "commit")
    assert r.status_code == 409 and r.json()["detail"] == "reservation_expired"
    assert await scalar(engine, "SELECT status FROM reservations") == "expired"
    assert await stock_rows(engine) == [("kyiv", 10, 0)]
    assert (
        await scalar(
            engine, "SELECT count(*) FROM outbox WHERE routing_key = :k", k="reservation.expired.v1"
        )
        == 1
    )
    again = await action(client, tokens, rid, "commit")
    assert again.status_code == 409
    assert (
        await scalar(
            engine, "SELECT count(*) FROM outbox WHERE routing_key = :k", k="reservation.expired.v1"
        )
        == 1
    )


async def test_sweeper_expires_and_emits_event(client, tokens, engine, app: FastAPI):
    world = await seed_world(engine, {("a", "kyiv"): 10})
    fresh = await reserve(client, tokens, reserve_body(lines=[(world.products["a"], 1)]))
    body = reserve_body(lines=[(world.products["a"], 4)])
    stale = (await reserve(client, tokens, body)).json()
    async with engine.begin() as conn:
        await conn.execute(
            text("UPDATE reservations SET expires_at = now() - interval '1 second' WHERE id = :i"),
            {"i": uuid.UUID(stale["reservation_id"])},
        )
    assert await expire_due(app.state.sessions, 100) == 1
    assert await expire_due(app.state.sessions, 100) == 0
    assert await stock_rows(engine) == [("kyiv", 9, 1)]  # only the fresh hold remains
    async with engine.connect() as conn:
        rows = (
            await conn.execute(text("SELECT routing_key, aggregate_id, body FROM outbox"))
        ).all()
    assert len(rows) == 1
    key, agg, env = rows[0]
    assert key == "reservation.expired.v1"
    assert str(agg) == body["order_id"]
    assert env["producer"] == "catalog"
    assert env["payload"] == {
        "reservation_id": stale["reservation_id"],
        "order_id": body["order_id"],
    }
    assert fresh.status_code == 201


async def test_reserve_requires_scope(client, tokens, engine):
    world = await seed_world(engine, {("a", "kyiv"): 10})
    body = reserve_body(lines=[(world.products["a"], 1)])
    headers = {
        "Authorization": f"Bearer {tokens.service('catalog:read')}",
        "Idempotency-Key": "k",
    }
    assert (
        await client.post("/internal/reservations", json=body, headers=headers)
    ).status_code == 403
    del headers["Authorization"]
    assert (
        await client.post("/internal/reservations", json=body, headers=headers)
    ).status_code == 401
    assert await stock_rows(engine) == [("kyiv", 10, 0)]


async def test_products_read_user_or_scope(client, tokens, engine):
    world = await seed_world(engine, {("a", "kyiv"): 10, ("b", "kyiv"): 1})
    a, b = world.products["a"], world.products["b"]
    user = {"Authorization": f"Bearer {tokens.user()}"}
    svc = {"Authorization": f"Bearer {tokens.service('catalog:read')}"}
    bad = {"Authorization": f"Bearer {tokens.service('catalog:reserve')}"}

    r = await client.get(f"/products/{a}", headers=user)
    assert r.status_code == 200
    assert r.json() == {"id": str(a), "sku": "SKU-a", "name": "a", "price_cents": 1999}
    assert (await client.get(f"/products/{a}", headers=svc)).status_code == 200
    assert (await client.get(f"/products/{a}", headers=bad)).status_code == 403
    assert (await client.get(f"/products/{a}")).status_code == 401
    assert (await client.get(f"/products/{uuid.uuid4()}", headers=user)).status_code == 404

    r = await client.get(f"/products?ids={a},{b}", headers=svc)
    assert r.status_code == 200
    assert {p["id"] for p in r.json()} == {str(a), str(b)}
    assert all(set(p) == {"id", "sku", "name", "price_cents"} for p in r.json())
    too_many = ",".join(str(uuid.uuid4()) for _ in range(101))
    assert (await client.get(f"/products?ids={too_many}", headers=svc)).status_code == 422
    assert (await client.get("/products?ids=nope", headers=svc)).status_code == 422


@pytest.mark.parametrize(
    "case",
    [
        "qty_zero",
        "qty_negative",
        "duplicate_product",
        "too_many_lines",
        "empty_lines",
        "lat_high",
        "lat_low",
        "lon_high",
        "lon_low",
        "unknown_product",
    ],
)
async def test_validation_422_cases(client, tokens, engine, case):
    world = await seed_world(engine, {("a", "kyiv"): 10, ("b", "kyiv"): 10})
    a = world.products["a"]
    body = reserve_body(lines=[(a, 1)])
    ghost = uuid.uuid4()
    match case:
        case "qty_zero":
            body["lines"][0]["qty"] = 0
        case "qty_negative":
            body["lines"][0]["qty"] = -2
        case "duplicate_product":
            body = reserve_body(lines=[(a, 1), (a, 2)])
        case "too_many_lines":
            body = reserve_body(lines=[(uuid.uuid4(), 1) for _ in range(51)])
        case "empty_lines":
            body["lines"] = []
        case "lat_high":
            body["customer_location"] = {**CUSTOMER, "lat": 90.1}
        case "lat_low":
            body["customer_location"] = {**CUSTOMER, "lat": -90.1}
        case "lon_high":
            body["customer_location"] = {**CUSTOMER, "lon": 180.5}
        case "lon_low":
            body["customer_location"] = {**CUSTOMER, "lon": -181}
        case "unknown_product":
            body = reserve_body(lines=[(a, 1), (ghost, 1)])
    r = await reserve(client, tokens, body)
    assert r.status_code == 422, r.text
    if case == "unknown_product":
        assert r.json() == {"detail": "unknown_product", "product_ids": [str(ghost)]}
    assert await scalar(engine, "SELECT count(*) FROM reservations") == 0
    assert await scalar(engine, "SELECT count(*) FROM idempotency_keys") == 0


async def test_sweeper_skips_poisoned_row_and_expires_others(client, tokens, engine, app):
    world = await seed_world(
        engine, {("bad", "kyiv"): 10, ("ok1", "kyiv"): 10, ("ok2", "kyiv"): 10}
    )
    ids = {}
    for name in ("bad", "ok1", "ok2"):
        body = reserve_body(lines=[(world.products[name], 3)])
        ids[name] = (await reserve(client, tokens, body)).json()["reservation_id"]
    await expire_now(engine)
    async with engine.begin() as conn:  # corrupt: expiry would drive reserved below zero
        await conn.execute(
            text("UPDATE stock SET reserved = 0 WHERE product_id = :p"),
            {"p": world.products["bad"]},
        )
    failed: set[uuid.UUID] = set()
    assert await expire_due(app.state.sessions, 100, failed) == 2
    assert failed == {uuid.UUID(ids["bad"])}
    async with engine.connect() as conn:
        rows = dict((await conn.execute(text("SELECT id::text, status FROM reservations"))).all())
    assert rows[ids["bad"]] == "held"
    assert rows[ids["ok1"]] == rows[ids["ok2"]] == "expired"
    # the poisoned row is not retried within the same pass
    assert await expire_due(app.state.sessions, 100, failed) == 0


async def test_sweeper_poisoned_row_does_not_block_rows_behind_it(client, tokens, engine, app):
    world = await seed_world(engine, {("bad", "kyiv"): 10, ("ok", "kyiv"): 10})
    bad = (await reserve(client, tokens, reserve_body(lines=[(world.products["bad"], 3)]))).json()
    ok = (await reserve(client, tokens, reserve_body(lines=[(world.products["ok"], 3)]))).json()
    await expire_now(engine)
    async with engine.begin() as conn:
        await conn.execute(
            text("UPDATE stock SET reserved = 0 WHERE product_id = :p"),
            {"p": world.products["bad"]},
        )
        # the poisoned reservation is the OLDEST, so it is first in every batch of 1
        await conn.execute(
            text(
                "UPDATE reservations SET expires_at = expires_at - interval '1 hour' WHERE id = :i"
            ),
            {"i": uuid.UUID(bad["reservation_id"])},
        )
    assert await sweep_pass(app.state.sessions, 1) == 1
    assert (
        await scalar(
            engine,
            "SELECT status FROM reservations WHERE id = :i",
            i=uuid.UUID(ok["reservation_id"]),
        )
        == "expired"
    )
