"""E2E failure scenarios from the spec (тестове-2.md), against the running compose stack.

Each test owns one product (so a leftover from one scenario can never leak stock into
another), resets that product's stock and runs on baseline chaos (autouse fixture), so every
test passes alone and in any order. Run: `uv run pytest -m e2e tests/e2e`.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections import Counter
from collections.abc import Awaitable
from datetime import UTC, datetime

import asyncpg
import httpx
import pytest
from conftest import (
    GATEWAY,
    OUTBOX_SERVICES,
    Lap,
    SetChaos,
    Span,
    Stack,
    StockLevel,
    User,
    adocker,
    container_id,
    db,
    db_fetch,
    db_val,
    dlq_depths,
    get_order,
    jaeger_search,
    jaeger_trace,
    new_traceparent,
    outbox_backlog,
    place_order,
    prom_scalar,
    reservations_of,
    reset_stock,
    stock_of,
    wait_for,
    wait_order_final,
)

pytestmark = pytest.mark.e2e

FINISH_S = 20  # spec: the happy-path order is CONFIRMED within 20 s


async def payment_of(order_id: str) -> dict[str, object]:
    """The payment row plus its op counts, from the payments DB (payments' own role)."""
    rows = await db_fetch(
        "payments",
        "SELECT p.id, p.status, p.amount_cents, p.captured_cents, p.refunded_cents, "
        "  count(o.id) FILTER (WHERE o.op = 'authorize') AS authorizes, "
        "  count(o.id) FILTER (WHERE o.op = 'capture') AS captures, "
        "  count(o.id) FILTER (WHERE o.op = 'capture' AND o.state = 'done') AS captures_done "
        "FROM payments p LEFT JOIN payment_ops o ON o.payment_id = p.id "
        "WHERE p.order_id = $1 GROUP BY p.id",
        uuid.UUID(order_id),
    )
    assert len(rows) == 1, f"expected one payment for order {order_id}, got {rows}"
    return dict(rows[0])


async def notifications_of(order_id: str) -> list[str]:
    rows = await db_fetch(
        "notifications",
        "SELECT template::text AS t FROM notifications WHERE order_id = $1 ORDER BY sent_at",
        uuid.UUID(order_id),
    )
    return [r["t"] for r in rows]


async def wait_backlog_and_dlq_empty(timeout: float) -> None:
    """Outbox drained in every producer's DB, every DLQ empty, and Prometheus agrees."""
    await wait_for(
        lambda: _all_zero(outbox_backlog()),
        timeout,
        what="outbox backlog 0 in " + ", ".join(OUTBOX_SERVICES),
        last=outbox_backlog,
    )
    depths = await asyncio.to_thread(dlq_depths)
    assert set(depths.values()) == {0}, f"DLQ not empty: {depths}"
    # The gauges as scraped (lag one scrape interval behind the DB).
    await wait_for(
        lambda: _prom_zero("sum(outbox_backlog)"), 60, what="Prometheus sum(outbox_backlog) == 0"
    )
    await wait_for(
        lambda: _prom_zero("sum(dlq_messages)"), 60, what="Prometheus sum(dlq_messages) == 0"
    )


async def _all_zero(backlog: Awaitable[dict[str, int]]) -> bool:
    return set((await backlog).values()) == {0}


async def _prom_zero(query: str) -> bool:
    return await prom_scalar(query) == 0


# ---------------------------------------------------------------------------------------
# 1. happy path


async def test_happy_path(
    stack: Stack, user_token: User, http: httpx.AsyncClient, lap: Lap
) -> None:
    product = stack.products["SKU-KEYBOARD"]
    await reset_stock(product, 40)
    trace_id, traceparent = new_traceparent()
    started = time.time()

    order_id = await place_order(
        http, user_token, [(product, 2)], headers={"traceparent": traceparent}
    )
    view = await wait_order_final(http, user_token, order_id, timeout=FINISH_S)
    elapsed = time.time() - started
    assert view["order"]["status"] == "CONFIRMED", view
    assert view["order"]["cancel_reason"] is None
    assert view["saga"]["status"] == "COMPLETED"
    assert elapsed <= FINISH_S

    # Stock: 2 left `available` and were committed (no longer reserved).
    assert await stock_of(product) == StockLevel(38, 0)
    reservations = await reservations_of(order_id)
    assert [r["status"] for r in reservations] == ["committed"]

    # Payment captured in full, exactly once.
    pay = await payment_of(order_id)
    total = view["order"]["total_cents"]
    assert pay["status"] == "captured"
    assert pay["amount_cents"] == pay["captured_cents"] == total == 2 * 8900
    assert (pay["authorizes"], pay["captures"], pay["captures_done"]) == (1, 1, 1)

    # The gateway aggregation shows the same thing to the customer.
    r = await http.get(f"{GATEWAY}/me/orders/{order_id}", headers=user_token.auth)
    assert r.status_code == 200, r.text
    agg = r.json()
    assert agg["partial"] is False and agg["unavailable"] == []
    assert agg["payment"]["status"] == "captured"
    assert agg["payment"]["captured_cents"] == total

    # Notification "sent" (row in the notifications DB) after the RabbitMQ hop.
    await wait_for(
        lambda: _has(notifications_of(order_id), "order_confirmed"),
        30,
        what="order_confirmed notification",
    )

    # ONE trace for the whole checkout: our traceparent on POST /orders is the root, and the
    # saga steps, catalog, payments (provider + webhook), the callback into orders and the
    # notifications consumer (after the broker hop) all join it.
    expected = {"gateway", "orders", "catalog", "payments", "notifications"}

    async def full_trace() -> list[Span] | None:
        spans = await jaeger_trace(trace_id)
        names = {(s.service, s.name) for s in spans}
        ok = expected <= {s.service for s in spans} and all(
            any(svc == want_svc and want in name for svc, name in names)
            for want_svc, want in (
                ("gateway", "POST /orders"),
                ("orders", "saga capture"),
                ("payments", "provider capture"),
                ("orders", "POST /internal/payments/callback"),
                ("orders", "order.confirmed.v1 send"),
                ("notifications", "notifications.events process"),
            )
        )
        return spans if ok else None

    async def seen() -> object:
        return sorted({(s.service, s.name) for s in await jaeger_trace(trace_id)})

    spans = await wait_for(full_trace, 60, interval=1, what=f"trace {trace_id}", last=seen)
    assert {s.trace_id for s in spans} == {trace_id}
    per_service = Counter(s.service for s in spans)
    print(f"trace {trace_id}: {dict(sorted(per_service.items()))}")
    # Every saga span of this order is in that one trace (no broken-off root traces).
    assert await jaeger_search("orders", {"order.id": order_id}, started) == {trace_id}


async def _has(items: Awaitable[list[str]], wanted: str) -> bool:
    return wanted in await items


# ---------------------------------------------------------------------------------------
# 2. payments returns 500 on authorize -> reservation released, order CANCELLED


async def test_authorize_500_cancels_and_releases(
    stack: Stack, user_token: User, http: httpx.AsyncClient, set_chaos: SetChaos
) -> None:
    product = stack.products["SKU-MOUSE"]
    await reset_stock(product, 25)
    await set_chaos(fail_authorize=True)

    order_id = await place_order(http, user_token, [(product, 3)])
    view = await wait_order_final(http, user_token, order_id, timeout=90)
    assert view["order"]["status"] == "CANCELLED", view
    assert view["order"]["cancel_reason"], view  # a reason is recorded
    assert view["saga"]["status"] == "CANCELLED"
    steps = [(s["step"], s["outcome"]) for s in view["saga"]["steps"]]
    assert ("reserve", "succeeded") in steps
    assert any(step == "authorize" and outcome != "succeeded" for step, outcome in steps)
    assert ("release", "succeeded") in steps and ("cancel", "succeeded") in steps

    # Stock is back to the original level and nothing is held.
    assert await stock_of(product) == StockLevel(25, 0)
    assert [r["status"] for r in await reservations_of(order_id)] == ["released"]
    # Nothing was charged: there is no authorized/captured payment for the order.
    rows = await db_fetch(
        "payments",
        "SELECT status::text AS s, captured_cents FROM payments WHERE order_id = $1",
        uuid.UUID(order_id),
    )
    assert all(r["s"] in ("voided", "failed") and r["captured_cents"] == 0 for r in rows), rows
    await wait_for(
        lambda: _has(notifications_of(order_id), "order_cancelled"),
        30,
        what="order_cancelled notification",
    )


# ---------------------------------------------------------------------------------------
# 3. docker kill orders worker mid-saga -> the saga finishes after the restart


async def test_kill_orders_mid_saga_resumes(
    stack: Stack, user_token: User, http: httpx.AsyncClient, set_chaos: SetChaos, lap: Lap
) -> None:
    product = stack.products["SKU-MONITOR"]
    await reset_stock(product, 10)
    # Constant provider latency (p99 == p50) of 3.5 s. Chaos latency applies to the payments
    # API call AND to the simulated provider, so it must stay under the runner's 5 s HTTP
    # timeout (5 s would time out every authorize call); the saga then sits in AWAIT_AUTH
    # for ~3.5 s until the authorized callback.
    await set_chaos(latency_p50_ms=3500, latency_p99_ms=3500)
    worker = await asyncio.to_thread(container_id, "orders-worker")

    order_id = await place_order(http, user_token, [(product, 1)])

    async def awaiting_auth() -> bool:
        view = await get_order(http, user_token, order_id)
        return bool(view["saga"]["step"] == "await_auth")

    await wait_for(awaiting_auth, 15, interval=0.1, what="saga step AWAIT_AUTH")
    lap("AWAIT_AUTH reached; docker kill orders-worker")
    await adocker(["kill", worker])
    state = (await adocker(["inspect", worker, "--format", "{{.State.Running}}"])).stdout
    assert state.strip() == "false"
    await asyncio.sleep(2)
    killed_view = await get_order(http, user_token, order_id)
    assert killed_view["order"]["status"] == "PENDING"  # nothing finished it meanwhile
    await adocker(["start", worker])
    lap("orders-worker started again")

    view = await wait_order_final(http, user_token, order_id, timeout=120)
    lap(f"order {view['order']['status']}")
    assert view["order"]["status"] == "CONFIRMED", view
    assert len(await reservations_of(order_id)) == 1
    assert [r["status"] for r in await reservations_of(order_id)] == ["committed"]
    pay = await payment_of(order_id)
    assert (pay["authorizes"], pay["captures"], pay["captures_done"]) == (1, 1, 1), pay
    assert pay["status"] == "captured"
    assert pay["captured_cents"] == pay["amount_cents"] == view["order"]["total_cents"]
    assert await stock_of(product) == StockLevel(9, 0)


# ---------------------------------------------------------------------------------------
# 4. broker restart -> no event lost (the outbox catches up)


async def test_broker_restart_no_event_lost(
    stack: Stack, user_token: User, http: httpx.AsyncClient, lap: Lap
) -> None:
    product = stack.products["SKU-CABLE"]
    await reset_stock(product, 100)
    await wait_backlog_and_dlq_empty(60)

    await adocker(["compose", "stop", "rabbitmq"], timeout=120)
    lap("rabbitmq stopped")
    try:
        order_ids = [await place_order(http, user_token, [(product, 1)]) for _ in range(5)]
        # Sagas talk HTTP only, so they finish without the broker ...
        views = [await wait_order_final(http, user_token, o, timeout=60) for o in order_ids]
        assert [v["order"]["status"] for v in views] == ["CONFIRMED"] * 5, views
        lap("5 orders CONFIRMED with the broker down")
        # ... while their events wait in the orders outbox (created + confirmed per order).
        pending = await db_val(
            "orders",
            "SELECT count(*) FROM outbox WHERE published_at IS NULL AND aggregate_id = ANY($1)",
            [uuid.UUID(o) for o in order_ids],
        )
        assert pending == 10, pending
        for o in order_ids:
            assert await notifications_of(o) == []  # nothing reached notifications yet
    finally:
        await adocker(["compose", "start", "rabbitmq"], timeout=180)
        lap("rabbitmq started")

    async def all_notified() -> bool:
        got = [await notifications_of(o) for o in order_ids]
        return all(n == ["order_confirmed"] for n in got)

    await wait_for(all_notified, 120, interval=1, what="5 order_confirmed notifications")
    lap("5 notifications")
    await wait_backlog_and_dlq_empty(60)
    published = await db_val(
        "orders",
        "SELECT count(*) FROM outbox WHERE published_at IS NOT NULL AND NOT failed "
        "AND aggregate_id = ANY($1)",
        [uuid.UUID(o) for o in order_ids],
    )
    assert published == 10
    rows = await db_fetch(
        "notifications",
        "SELECT order_id, template::text AS t FROM notifications WHERE order_id = ANY($1)",
        [uuid.UUID(o) for o in order_ids],
    )
    assert sorted(str(r["order_id"]) for r in rows) == sorted(order_ids)  # exactly one each
    assert await stock_of(product) == StockLevel(95, 0)


# ---------------------------------------------------------------------------------------
# 5. duplicate callback from payments -> a single capture


async def test_duplicate_callback_single_capture(
    stack: Stack, user_token: User, http: httpx.AsyncClient, set_chaos: SetChaos
) -> None:
    product = stack.products["SKU-HEADSET"]
    await reset_stock(product, 20)
    await set_chaos(duplicate_callback_rate=1.0)
    since = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S")

    order_id = await place_order(http, user_token, [(product, 2)])
    view = await wait_order_final(http, user_token, order_id, timeout=60)
    assert view["order"]["status"] == "CONFIRMED", view

    pay = await payment_of(order_id)
    assert pay["status"] == "captured"
    assert pay["captures"] == 1 and pay["captures_done"] == 1, pay
    assert pay["captured_cents"] == pay["amount_cents"] == view["order"]["total_cents"]
    assert pay["refunded_cents"] == 0
    assert await stock_of(product) == StockLevel(18, 0)

    # The duplicates really were delivered: every callback of this payment (authorized,
    # captured) reached orders twice, and the second delivery was recognised as a duplicate.
    callback_ids = {
        str(r["message_id"])
        for r in await db_fetch(
            "payments",
            "SELECT message_id FROM outbox WHERE sink = 'webhook' AND aggregate_id = $1",
            uuid.UUID(order_id),
        )
    }
    assert len(callback_ids) == 2, callback_ids
    processed = await db_val(
        "orders",
        "SELECT count(*) FROM processed_callbacks WHERE callback_id = ANY($1)",
        [uuid.UUID(c) for c in callback_ids],
    )
    assert processed == 2

    async def duplicates_logged() -> set[str] | None:
        logs = (
            await adocker(["compose", "logs", "--no-log-prefix", "--since", since, "orders-api"])
        ).stdout
        dups = set()
        for line in logs.splitlines():
            if '"callback_duplicate"' in line:
                dups.add(json.loads(line).get("callback_id"))
        return dups if callback_ids <= dups else None

    await wait_for(duplicates_logged, 15, what="a callback_duplicate log line per callback")


# ---------------------------------------------------------------------------------------
# 6. 200 parallel orders against a stock of 50


async def test_200_parallel_orders_stock_50(stack: Stack, load_user: User, lap: Lap) -> None:
    product = stack.products["SKU-WIDGET"]
    await reset_stock(product, 50)
    samples: list[tuple[int, int]] = []
    stop = asyncio.Event()

    async def sample_stock() -> None:
        # Sample available/reserved on every stock row of the product all through the test.
        async with db("catalog") as conn:
            while not stop.is_set():
                rows = await conn.fetch(
                    "SELECT available, reserved FROM stock WHERE product_id = $1",
                    uuid.UUID(product),
                )
                for r in rows:
                    samples.append((r["available"], r["reserved"]))
                await asyncio.sleep(0.05)

    sampler = asyncio.create_task(sample_stock())
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=200)
    try:
        async with httpx.AsyncClient(timeout=120, limits=limits) as client:
            start = asyncio.Event()

            async def one(i: int) -> str:
                await start.wait()
                return await place_order(
                    client, load_user, [(product, 1)], key=f"load-{uuid.uuid4()}"
                )

            tasks = [asyncio.create_task(one(i)) for i in range(200)]
            await asyncio.sleep(0.2)
            start.set()  # release all 200 POSTs at once
            order_ids = await asyncio.gather(*tasks)
            lap("200 POST /orders accepted")
            assert len(set(order_ids)) == 200

            ids = [uuid.UUID(o) for o in order_ids]

            async def all_final() -> list[asyncpg.Record] | None:
                rows = await db_fetch(
                    "orders",
                    "SELECT o.status::text AS status, o.cancel_reason, s.status::text AS saga "
                    "FROM orders o JOIN sagas s ON s.order_id = o.id WHERE o.id = ANY($1)",
                    ids,
                )
                finished = [
                    r
                    for r in rows
                    if r["status"] in ("CONFIRMED", "CANCELLED")
                    and r["saga"] in ("COMPLETED", "CANCELLED")
                ]
                return rows if len(finished) == 200 else None

            async def progress() -> object:
                rows = await db_fetch(
                    "orders",
                    "SELECT status::text AS s, count(*) AS n FROM orders WHERE id = ANY($1) "
                    "GROUP BY 1",
                    ids,
                )
                return {r["s"]: r["n"] for r in rows}

            rows = await wait_for(
                all_final, 240, interval=1, what="all 200 orders final", last=progress
            )
            lap("all 200 orders final")
    finally:
        stop.set()
        await sampler

    outcome = Counter((r["status"], r["cancel_reason"]) for r in rows)
    assert outcome == {("CONFIRMED", None): 50, ("CANCELLED", "insufficient_stock"): 150}, outcome
    assert await stock_of(product) == StockLevel(0, 0)
    assert samples, "the stock sampler took no samples"
    assert min(a for a, _ in samples) >= 0 and min(r for _, r in samples) >= 0
    assert any(a == 0 for a, _ in samples)
    print(f"{len(samples)} stock samples, min available {min(a for a, _ in samples)}")
    # The 50 confirmed orders hold committed reservations and full captures; nothing else.
    committed = await db_val(
        "catalog",
        "SELECT count(*) FROM reservations WHERE order_id = ANY($1) AND status = 'committed'",
        ids,
    )
    assert committed == 50
    captured = await db_val(
        "payments",
        "SELECT count(*) FROM payments WHERE order_id = ANY($1) AND status = 'captured' "
        "AND captured_cents = amount_cents",
        ids,
    )
    assert captured == 50
