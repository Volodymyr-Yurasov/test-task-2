"""Idempotent demo data: 3 warehouses, 6 products with stock.

  python -m catalog.seed_demo [--json]

Run inside the catalog container (it uses catalog's own DB credentials); the stack-level
entry point is scripts/load_demo_data.py. Fixed UUIDs make re-runs and e2e scripts
predictable. Existing rows (incl. stock levels) are never overwritten, so re-running never
undoes live reservations or operator changes; use `python -m catalog.admin set-stock` to
reset a level.
"""

import argparse
import asyncio
import json
import uuid
from typing import Any

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from catalog.settings import Settings

log = structlog.get_logger(__name__)

NS = uuid.UUID("5f0b8c1e-6a52-4c53-9d7e-0c6f5b1a2d34")


def _id(kind: str, name: str) -> uuid.UUID:
    return uuid.uuid5(NS, f"{kind}:{name}")


WAREHOUSES = {"kyiv": (50.4501, 30.5234), "lviv": (49.8397, 24.0297), "odesa": (46.4825, 30.7233)}

# sku -> (name, price_cents, {warehouse: available})
PRODUCTS = {
    "SKU-KEYBOARD": ("Mechanical keyboard", 8900, {"kyiv": 40}),
    "SKU-MOUSE": ("Wireless mouse", 3500, {"lviv": 25}),
    "SKU-MONITOR": ("27in monitor", 22900, {"odesa": 10}),
    "SKU-HEADSET": ("USB headset", 5900, {"kyiv": 15, "lviv": 15, "odesa": 15}),  # spread
    "SKU-CABLE": ("USB-C cable", 900, {"kyiv": 200, "odesa": 100}),
    # Single-warehouse product for load/e2e scenarios: one set-stock call resets it.
    "SKU-WIDGET": ("Test widget", 1000, {"kyiv": 50}),
}


async def run_seed(sessions: async_sessionmaker[AsyncSession]) -> dict[str, dict[str, str]]:
    async with sessions() as session, session.begin():
        for name, (lat, lon) in WAREHOUSES.items():
            await session.execute(
                text(
                    "INSERT INTO warehouses (id, name, lat, lon) VALUES (:i, :n, :a, :o) "
                    "ON CONFLICT (name) DO NOTHING"
                ),
                {"i": _id("warehouse", name), "n": name, "a": lat, "o": lon},
            )
        for sku, (name, price, spread) in PRODUCTS.items():
            await session.execute(
                text(
                    "INSERT INTO products (id, sku, name, price_cents) VALUES (:i, :s, :n, :p) "
                    "ON CONFLICT (sku) DO NOTHING"
                ),
                {"i": _id("product", sku), "s": sku, "n": name, "p": price},
            )
            for wh, qty in spread.items():
                await session.execute(
                    text(
                        "INSERT INTO stock (product_id, warehouse_id, available, reserved) "
                        "VALUES (:p, :w, :q, 0) ON CONFLICT DO NOTHING"
                    ),
                    {"p": _id("product", sku), "w": _id("warehouse", wh), "q": qty},
                )
    return {
        "warehouses": {n: str(_id("warehouse", n)) for n in WAREHOUSES},
        "products": {s: str(_id("product", s)) for s in PRODUCTS},
    }


async def report(sessions: async_sessionmaker[AsyncSession]) -> dict[str, Any]:
    """Current state of the seeded rows, read back from the DB (not the seed constants)."""
    product_ids = [_id("product", s) for s in PRODUCTS]
    async with sessions() as session:
        warehouses = await session.execute(
            text("SELECT id, name, lat, lon FROM warehouses ORDER BY name")
        )
        products = await session.execute(
            text(
                "SELECT id, sku, name, price_cents FROM products WHERE id = ANY(:ids) ORDER BY sku"
            ),
            {"ids": product_ids},
        )
        stock = await session.execute(
            text(
                "SELECT p.sku, w.name, s.available, s.reserved FROM stock s "
                "JOIN products p ON p.id = s.product_id "
                "JOIN warehouses w ON w.id = s.warehouse_id "
                "WHERE s.product_id = ANY(:ids) ORDER BY p.sku, w.name"
            ),
            {"ids": product_ids},
        )
        return {
            "warehouses": [
                {"id": str(i), "name": n, "lat": lat, "lon": lon} for i, n, lat, lon in warehouses
            ],
            "products": [
                {"id": str(i), "sku": s, "name": n, "price_cents": p} for i, s, n, p in products
            ],
            "stock": [
                {"sku": s, "warehouse": w, "available": a, "reserved": r} for s, w, a, r in stock
            ],
        }


async def main(argv: list[str] | None = None) -> None:
    from shopflow_common.db import make_engine, session_factory

    ap = argparse.ArgumentParser(prog="catalog.seed_demo")
    ap.add_argument("--json", action="store_true", help="print the seeded state as JSON")
    args = ap.parse_args(argv)
    engine = make_engine(Settings().resolved_database_url())
    try:
        sessions = session_factory(engine)
        ids = await run_seed(sessions)
        state = await report(sessions)
    finally:
        await engine.dispose()
    if args.json:
        print(json.dumps(state))
        return
    for kind, mapping in ids.items():
        for name, value in mapping.items():
            print(f"{kind[:-1]} {name} {value}")


if __name__ == "__main__":
    asyncio.run(main())
