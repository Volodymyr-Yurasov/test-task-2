"""Reservation state machine and stock movements (all inside the caller's transaction).

Lock order (deadlock-free): `reserve` locks stock rows ordered by (product_id, warehouse_id);
commit/release/return/expiry first lock the reservation row, then touch stock rows in the same
global (product_id, warehouse_id) order. Stock updates NEVER commit; the caller owns the
transaction.
"""

from dataclasses import dataclass
from typing import Any
from uuid import UUID

import structlog
from opentelemetry import trace
from opentelemetry.context import Context
from shopflow_common.events.catalog import ReservationExpiredV1
from shopflow_common.outbox import add_event
from shopflow_common.telemetry import untraced
from sqlalchemy import bindparam, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from catalog.domain.allocation import InsufficientStock, Line, StockRow, allocate
from catalog.domain.geo import GeoPoint

log = structlog.get_logger(__name__)
tracer = trace.get_tracer("catalog.reservations")

type Delta = tuple[int, int]  # (d_available, d_reserved)


@dataclass(frozen=True)
class Outcome:
    """Result of a business operation.

    keep=True: everything written in the transaction is committed and the response is stored
    for idempotent replay. keep=False: the transaction is rolled back (nothing stored).
    """

    status: int
    body: dict[str, Any]
    keep: bool = True


_LOAD_STOCK = text(
    "SELECT s.product_id, s.warehouse_id, s.available, w.lat, w.lon FROM stock s "
    "JOIN warehouses w ON w.id = s.warehouse_id WHERE s.product_id = ANY(:ids) "
    "ORDER BY s.product_id, s.warehouse_id FOR UPDATE OF s"
).bindparams(bindparam("ids"))

_APPLY = text(
    "UPDATE stock SET available = available + :da, reserved = reserved + :dr "
    "WHERE product_id = :p AND warehouse_id = :w"
)


async def _apply_deltas(session: AsyncSession, deltas: dict[tuple[UUID, UUID], Delta]) -> None:
    for (product_id, warehouse_id), (da, dr) in sorted(deltas.items()):
        await session.execute(_APPLY, {"da": da, "dr": dr, "p": product_id, "w": warehouse_id})


def _add(deltas: dict[tuple[UUID, UUID], Delta], key: tuple[UUID, UUID], da: int, dr: int) -> None:
    a, r = deltas.get(key, (0, 0))
    deltas[key] = (a + da, r + dr)


async def _items(
    session: AsyncSession, reservation_ids: list[UUID]
) -> list[tuple[UUID, UUID, int]]:
    rows = await session.execute(
        text(
            "SELECT product_id, warehouse_id, qty FROM reservation_items "
            "WHERE reservation_id = ANY(:ids)"
        ),
        {"ids": reservation_ids},
    )
    return [(r[0], r[1], r[2]) for r in rows]


def _view(rid: UUID, order_id: UUID, status: str) -> dict[str, Any]:
    return {"reservation_id": str(rid), "order_id": str(order_id), "status": status}


async def reserve(
    session: AsyncSession,
    order_id: UUID,
    lines: list[Line],
    customer: GeoPoint,
    ttl_seconds: int,
) -> Outcome:
    existing = (
        await session.execute(
            text("SELECT id FROM reservations WHERE order_id = :o"), {"o": order_id}
        )
    ).first()
    if existing is not None:
        return Outcome(409, {"detail": "reservation_exists"}, keep=False)

    product_ids = sorted({line.product_id for line in lines})
    known = {
        r[0]
        for r in await session.execute(
            text("SELECT id FROM products WHERE id = ANY(:ids)"), {"ids": product_ids}
        )
    }
    unknown = [str(p) for p in product_ids if p not in known]
    if unknown:
        return Outcome(422, {"detail": "unknown_product", "product_ids": unknown}, keep=False)

    stock = [
        StockRow(r[0], r[1], r[2], GeoPoint(r[3], r[4]))
        for r in await session.execute(_LOAD_STOCK, {"ids": product_ids})
    ]
    result = allocate(lines, stock, customer)
    if isinstance(result, InsufficientStock):
        # Nothing was written besides the idempotency row: keep it so retries replay the 409.
        return Outcome(
            409,
            {"detail": "insufficient_stock", "product_ids": [str(p) for p in result.product_ids]},
        )

    deltas: dict[tuple[UUID, UUID], Delta] = {}
    for a in result:
        _add(deltas, (a.product_id, a.warehouse_id), -a.qty, a.qty)
    await _apply_deltas(session, deltas)
    try:
        async with session.begin_nested():
            row = (
                await session.execute(
                    text(
                        "INSERT INTO reservations (order_id, status, expires_at) VALUES "
                        "(:o, 'held', now() + make_interval(secs => :ttl)) "
                        "RETURNING id, expires_at"
                    ),
                    {"o": order_id, "ttl": ttl_seconds},
                )
            ).one()
            for a in result:
                await session.execute(
                    text(
                        "INSERT INTO reservation_items (reservation_id, product_id, "
                        "warehouse_id, qty) VALUES (:r, :p, :w, :q)"
                    ),
                    {"r": row[0], "p": a.product_id, "w": a.warehouse_id, "q": a.qty},
                )
    except IntegrityError:  # concurrent reserve for the same order under another key
        return Outcome(409, {"detail": "reservation_exists"}, keep=False)
    body = {
        **_view(row[0], order_id, "held"),
        "expires_at": row[1].isoformat(),
        "items": [
            {"product_id": str(a.product_id), "warehouse_id": str(a.warehouse_id), "qty": a.qty}
            for a in sorted(result, key=lambda a: (a.product_id, a.warehouse_id))
        ],
    }
    return Outcome(201, body)


async def _expire(session: AsyncSession, reservations: list[tuple[UUID, UUID]]) -> None:
    """Mark locked held reservations expired, release their stock, emit events.

    Stock rows of ALL given reservations are updated in one globally ordered pass.
    """
    deltas: dict[tuple[UUID, UUID], Delta] = {}
    for p, w, q in await _items(session, [rid for rid, _ in reservations]):
        _add(deltas, (p, w), q, -q)
    await _apply_deltas(session, deltas)
    for rid, order_id in reservations:
        await session.execute(
            text("UPDATE reservations SET status = 'expired' WHERE id = :i"), {"i": rid}
        )
        await add_event(
            session,
            "reservation.expired",
            1,
            order_id,
            ReservationExpiredV1(reservation_id=rid, order_id=order_id),
            producer="catalog",
        )


async def _lock(session: AsyncSession, rid: UUID) -> tuple[UUID, str, bool] | None:
    """Lock the reservation row: (order_id, status, past_expiry)."""
    row = (
        await session.execute(
            text(
                "SELECT order_id, status, expires_at <= now() FROM reservations "
                "WHERE id = :i FOR UPDATE"
            ),
            {"i": rid},
        )
    ).first()
    return None if row is None else (row[0], row[1], row[2])


_NOT_FOUND = Outcome(404, {"detail": "reservation_not_found"}, keep=False)


async def _move(
    session: AsyncSession, rid: UUID, new_status: str, da_sign: int, dr_sign: int
) -> None:
    deltas: dict[tuple[UUID, UUID], Delta] = {}
    for p, w, q in await _items(session, [rid]):
        _add(deltas, (p, w), da_sign * q, dr_sign * q)
    await _apply_deltas(session, deltas)
    await session.execute(
        text("UPDATE reservations SET status = :s WHERE id = :i"), {"s": new_status, "i": rid}
    )


def _conflict(status: str) -> Outcome:
    return Outcome(409, {"detail": f"reservation_{status}"})


async def commit(session: AsyncSession, rid: UUID) -> Outcome:
    locked = await _lock(session, rid)
    if locked is None:
        return _NOT_FOUND
    order_id, status, past_expiry = locked
    if status == "committed":
        return Outcome(200, _view(rid, order_id, "committed"))
    if status == "held" and past_expiry:
        await _expire(session, [(rid, order_id)])
        return _conflict("expired")
    if status != "held":
        return _conflict(status)
    await _move(session, rid, "committed", 0, -1)
    return Outcome(200, _view(rid, order_id, "committed"))


async def release(session: AsyncSession, rid: UUID) -> Outcome:
    locked = await _lock(session, rid)
    if locked is None:
        return _NOT_FOUND
    order_id, status, _ = locked
    if status in ("released", "expired"):
        return Outcome(200, _view(rid, order_id, status))
    if status != "held":
        return _conflict(status)  # committed: use return
    await _move(session, rid, "released", 1, -1)
    return Outcome(200, _view(rid, order_id, "released"))


async def return_(session: AsyncSession, rid: UUID) -> Outcome:
    locked = await _lock(session, rid)
    if locked is None:
        return _NOT_FOUND
    order_id, status, _ = locked
    if status == "returned":
        return Outcome(200, _view(rid, order_id, "returned"))
    if status != "committed":
        return _conflict(status)
    await _move(session, rid, "returned", 1, 0)
    return Outcome(200, _view(rid, order_id, "returned"))


async def expire_due(
    sessions: async_sessionmaker[AsyncSession],
    batch_size: int,
    failed: set[UUID] | None = None,
) -> int:
    """Expire up to `batch_size` due held reservations in one transaction. Returns the count.

    FOR UPDATE SKIP LOCKED lets several sweepers (and concurrent commits) coexist. Ids in
    `failed` are excluded from selection; ids that fail here are added to it, so a poisoned
    reservation can neither roll back its neighbours nor be re-selected ahead of the rest.

    Fast path: the whole batch in one savepoint with a single globally ordered stock pass
    (no lock-order cycles). Only if that fails is each reservation isolated in its own savepoint.
    """
    failed = failed if failed is not None else set()
    async with sessions() as session, session.begin():
        with untraced():  # polled every few seconds; usually finds nothing
            rows = (
                await session.execute(
                    text(
                        "SELECT id, order_id FROM reservations WHERE status = 'held' "
                        "AND expires_at < now() AND id <> ALL(:failed) "
                        "ORDER BY expires_at LIMIT :n FOR UPDATE SKIP LOCKED"
                    ),
                    {"n": batch_size, "failed": list(failed)},
                )
            ).all()
        batch = [(r[0], r[1]) for r in rows]
        if not batch:
            return 0
        # Real work: traced as its own root (the reservation.expired events join this trace).
        with tracer.start_as_current_span(
            "expire reservations", context=Context(), attributes={"reservations": len(batch)}
        ):
            return await _expire_batch(session, batch, failed)


async def _expire_batch(
    session: AsyncSession, batch: list[tuple[UUID, UUID]], failed: set[UUID]
) -> int:
    try:
        async with session.begin_nested():
            await _expire(session, batch)
        return len(batch)
    except Exception:  # noqa: BLE001 - isolate the offender(s) below
        log.warning("expiry_batch_failed_isolating", size=len(batch), exc_info=True)
    done = 0
    for rid, order_id in batch:
        try:
            async with session.begin_nested():
                await _expire(session, [(rid, order_id)])
            done += 1
        except Exception:  # noqa: BLE001
            log.error("expiry_failed", reservation_id=str(rid), exc_info=True)
            failed.add(rid)
    return done
