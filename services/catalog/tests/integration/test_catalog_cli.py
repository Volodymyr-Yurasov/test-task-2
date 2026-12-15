import pytest
from catalog import admin, seed_demo
from catalog_support import seed_world
from sqlalchemy import text

pytestmark = pytest.mark.integration


async def test_admin_set_and_show_stock(engine, settings, capsys):
    world = await seed_world(engine, {("a", "kyiv"): 10})
    async with engine.begin() as conn:
        await conn.execute(text("UPDATE stock SET reserved = 4"))
    p, w = world.products["a"], world.warehouses["kyiv"]
    await admin.set_stock(engine, p, w, 25)
    await admin.show_stock(engine, p)
    out = capsys.readouterr().out
    assert "kyiv" in out and "25" in out
    async with engine.connect() as conn:
        row = (await conn.execute(text("SELECT available, reserved FROM stock"))).one()
    assert tuple(row) == (25, 4)  # reserved is NOT touched


async def test_seed_demo_is_idempotent(engine, settings):
    async with engine.begin() as conn:
        await conn.execute(
            text("TRUNCATE reservation_items, reservations, stock, products, warehouses CASCADE")
        )
    from shopflow_common.db import session_factory

    sf = session_factory(engine)
    first = await seed_demo.run_seed(sf)
    async with engine.begin() as conn:
        await conn.execute(text("UPDATE stock SET available = 1"))
    second = await seed_demo.run_seed(sf)
    assert first == second
    async with engine.connect() as conn:
        counts = (
            await conn.execute(
                text(
                    "SELECT (SELECT count(*) FROM warehouses), (SELECT count(*) FROM products),"
                    " (SELECT count(*) FROM stock), (SELECT max(available) FROM stock)"
                )
            )
        ).one()
    assert counts[0] == 3 and counts[1] == len(seed_demo.PRODUCTS)
    assert counts[3] == 1  # re-seeding never overwrites existing stock

    state = await seed_demo.report(sf)
    assert {w["name"] for w in state["warehouses"]} == {"kyiv", "lviv", "odesa"}
    assert len({(w["lat"], w["lon"]) for w in state["warehouses"]}) == 3
    assert {p["sku"]: p["id"] for p in state["products"]} == second["products"]
    headset = [s for s in state["stock"] if s["sku"] == "SKU-HEADSET"]
    assert len(headset) == 3  # split across every warehouse
    assert all(s["available"] == 1 and s["reserved"] == 0 for s in state["stock"])


async def test_set_stock_preserves_reserved(client, tokens, engine):
    from catalog import admin
    from catalog_support import action, reserve, reserve_body, stock_rows

    world = await seed_world(engine, {("a", "kyiv"): 10})
    p, w = world.products["a"], world.warehouses["kyiv"]
    rid = (await reserve(client, tokens, reserve_body(lines=[(p, 4)]))).json()["reservation_id"]
    await admin.set_stock(engine, p, w, 50)
    assert await stock_rows(engine) == [("kyiv", 50, 4)]
    r = await action(client, tokens, rid, "release")
    assert r.status_code == 200
    assert await stock_rows(engine) == [("kyiv", 54, 0)]
