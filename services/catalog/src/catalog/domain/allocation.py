"""Pure stock allocation: nearest warehouse first, greedy, all-or-nothing."""

from collections import defaultdict
from dataclasses import dataclass
from uuid import UUID

from catalog.domain.geo import GeoPoint, haversine_km


@dataclass(frozen=True, slots=True)
class Line:
    product_id: UUID
    qty: int


@dataclass(frozen=True, slots=True)
class StockRow:
    product_id: UUID
    warehouse_id: UUID
    available: int
    location: GeoPoint


@dataclass(frozen=True, slots=True)
class Allocation:
    product_id: UUID
    warehouse_id: UUID
    qty: int


@dataclass(frozen=True, slots=True)
class InsufficientStock:
    product_ids: tuple[UUID, ...]


def allocate(
    lines: list[Line], stock: list[StockRow], customer: GeoPoint
) -> list[Allocation] | InsufficientStock:
    """Take each line greedily from warehouses sorted by (distance asc, available desc, id asc).

    A line may be split across warehouses. If any line cannot be covered, nothing is allocated
    and every short product is reported.
    """
    by_product: dict[UUID, list[StockRow]] = defaultdict(list)
    for r in stock:
        by_product[r.product_id].append(r)
    left = {(r.product_id, r.warehouse_id): r.available for r in stock}

    allocations: list[Allocation] = []
    short: list[UUID] = []
    for line in lines:
        ranked = sorted(
            by_product.get(line.product_id, []),
            key=lambda r: (
                haversine_km(customer, r.location),
                -r.available,
                r.warehouse_id.int,
            ),
        )
        need = line.qty
        taken: list[Allocation] = []
        for r in ranked:
            if need == 0:
                break
            have = left[(r.product_id, r.warehouse_id)]
            q = min(need, have)
            if q > 0:
                taken.append(Allocation(r.product_id, r.warehouse_id, q))
                need -= q
        if need > 0:
            short.append(line.product_id)
            continue
        for a in taken:
            left[(a.product_id, a.warehouse_id)] -= a.qty
        allocations.extend(taken)
    if short:
        return InsufficientStock(tuple(short))
    return allocations
