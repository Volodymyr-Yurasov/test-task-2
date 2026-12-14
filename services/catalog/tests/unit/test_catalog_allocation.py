import uuid

import pytest
from catalog.domain.allocation import (
    Allocation,
    InsufficientStock,
    Line,
    StockRow,
    allocate,
)
from catalog.domain.geo import GeoPoint, haversine_km

pytestmark = pytest.mark.unit

KYIV = GeoPoint(50.45, 30.52)
LVIV = GeoPoint(49.84, 24.03)
ODESA = GeoPoint(46.48, 30.72)
P = uuid.UUID(int=1)


def wh(n: int) -> uuid.UUID:
    return uuid.UUID(int=1000 + n)


def row(n: int, available: int, where: GeoPoint, product: uuid.UUID = P) -> StockRow:
    return StockRow(product, wh(n), available, where)


def test_haversine_known_distance():
    assert haversine_km(KYIV, LVIV) == pytest.approx(468, abs=5)
    assert haversine_km(KYIV, KYIV) == 0


def test_nearest_first():
    stock = [row(1, 10, LVIV), row(2, 10, ODESA), row(3, 10, KYIV)]
    result = allocate([Line(P, 4)], stock, KYIV)
    assert result == [Allocation(P, wh(3), 4)]


def test_tie_breaks_by_largest_stock():
    # Two warehouses at the same spot: the one with more stock wins.
    stock = [row(1, 5, KYIV), row(2, 50, KYIV)]
    assert allocate([Line(P, 3)], stock, LVIV) == [Allocation(P, wh(2), 3)]


def test_tie_breaks_deterministically_by_warehouse_id():
    stock = [row(2, 7, KYIV), row(1, 7, KYIV)]
    assert allocate([Line(P, 3)], stock, LVIV) == [Allocation(P, wh(1), 3)]
    assert allocate([Line(P, 3)], list(reversed(stock)), LVIV) == [Allocation(P, wh(1), 3)]


def test_splits_across_warehouses():
    stock = [row(1, 3, KYIV), row(2, 4, ODESA), row(3, 100, LVIV)]
    result = allocate([Line(P, 9)], stock, KYIV)
    assert result == [Allocation(P, wh(1), 3), Allocation(P, wh(2), 4), Allocation(P, wh(3), 2)]


def test_insufficient_total_returns_error():
    other = uuid.UUID(int=2)
    stock = [row(1, 3, KYIV), row(2, 4, LVIV), row(1, 50, KYIV, other)]
    result = allocate([Line(P, 8), Line(other, 5)], stock, KYIV)
    assert result == InsufficientStock((P,))


def test_unstocked_product_is_insufficient():
    assert allocate([Line(P, 1)], [], KYIV) == InsufficientStock((P,))
