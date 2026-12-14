"""Operator CLI.

python -m catalog.admin set-stock --product <uuid> --warehouse <uuid> --available N
python -m catalog.admin show-stock --product <uuid>
"""

import argparse
import asyncio
import uuid

from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncEngine

from catalog.db.models import Stock
from catalog.settings import Settings


async def set_stock(
    engine: AsyncEngine, product: uuid.UUID, warehouse: uuid.UUID, available: int
) -> None:
    """Set available stock and reset reserved to 0 (e2e/test reset; skips held reservations)."""
    if available < 0:
        raise ValueError("available must be >= 0")
    stmt = insert(Stock).values(
        product_id=product, warehouse_id=warehouse, available=available, reserved=0
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=[Stock.product_id, Stock.warehouse_id],
        set_={"available": available, "reserved": 0},
    )
    async with engine.begin() as conn:
        await conn.execute(stmt)
    print(f"stock set: product={product} warehouse={warehouse} available={available} reserved=0")


async def show_stock(engine: AsyncEngine, product: uuid.UUID) -> None:
    async with engine.connect() as conn:
        rows = await conn.execute(
            text(
                "SELECT w.id, w.name, s.available, s.reserved FROM stock s "
                "JOIN warehouses w ON w.id = s.warehouse_id WHERE s.product_id = :p "
                "ORDER BY w.name"
            ),
            {"p": product},
        )
        print(f"{'warehouse_id':36}  {'name':12} {'available':>9} {'reserved':>8}")
        for wid, name, available, reserved in rows:
            print(f"{wid!s:36}  {name:12} {available:>9} {reserved:>8}")


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="catalog.admin")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("set-stock")
    s.add_argument("--product", type=uuid.UUID, required=True)
    s.add_argument("--warehouse", type=uuid.UUID, required=True)
    s.add_argument("--available", type=int, required=True)
    sh = sub.add_parser("show-stock")
    sh.add_argument("--product", type=uuid.UUID, required=True)
    return p


async def _main(argv: list[str] | None) -> None:
    from shopflow_common.db import make_engine

    args = _parser().parse_args(argv)
    engine = make_engine(Settings().resolved_database_url())
    try:
        if args.cmd == "set-stock":
            await set_stock(engine, args.product, args.warehouse, args.available)
        else:
            await show_stock(engine, args.product)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(_main(None))
