"""Saga integration: Postgres container + respx-mocked catalog/payments + frozen clock."""

import asyncio
import uuid
from typing import Any

import httpx
import pytest
from orders.consumer import reservation_expired_handler
from orders.domain.saga import Command, Step, StepSucceeded
from orders.runner import SagaRunner
from orders.steps import StepResult
from orders_support import (
    Clock,
    Fake,
    HookedExecutor,
    Tokens,
    callback_body,
    drain,
    make_runner,
    metric,
    post_order,
    respond,
    rows,
    run_until_terminal,
    scalar,
    send_callback,
)
from shopflow_common.db import session_factory
from shopflow_common.events.catalog import ReservationExpiredV1
from shopflow_common.events.envelope import EventEnvelope
from sqlalchemy.ext.asyncio import AsyncEngine

pytestmark = pytest.mark.integration

P1 = str(uuid.UUID("00000000-0000-4000-8000-000000000001"))
P2 = str(uuid.UUID("00000000-0000-4000-8000-000000000002"))
USER = str(uuid.UUID("00000000-0000-4000-8000-0000000000a1"))
LINES = [{"product_id": P1, "qty": 2}, {"product_id": P2, "qty": 1}]
TOTAL = 2 * 1000 + 250


@pytest.fixture(autouse=True)
def _prices(fake: Fake) -> None:
    fake.prices.update({P1: 1000, P2: 250})


async def _order(client: httpx.AsyncClient, tokens: Tokens) -> str:
    resp = await post_order(client, tokens, USER, LINES)
    assert resp.status_code == 202, resp.text
    return str(resp.json()["order_id"])


async def _saga(engine: AsyncEngine, order_id: str) -> dict[str, Any]:
    return (
        await rows(
            engine,
            "SELECT status::text AS status, step, state, next_run_at, lease_owner "
            "FROM sagas WHERE order_id = :o",
            o=order_id,
        )
    )[0]


async def _order_status(engine: AsyncEngine, order_id: str) -> tuple[str, str | None]:
    r = (
        await rows(
            engine, "SELECT status::text AS s, cancel_reason FROM orders WHERE id = :o", o=order_id
        )
    )[0]
    return r["s"], r["cancel_reason"]


async def _events(engine: AsyncEngine, order_id: str) -> list[str]:
    return [
        r["routing_key"]
        for r in await rows(
            engine,
            "SELECT routing_key FROM outbox WHERE aggregate_id = :o ORDER BY aggregate_seq",
            o=order_id,
        )
    ]


async def _callback(
    client: httpx.AsyncClient,
    tokens: Tokens,
    engine: AsyncEngine,
    order_id: str,
    kind: str,
    callback_id: str | None = None,
) -> httpx.Response:
    saga = await _saga(engine, order_id)
    pid = saga["state"]["payment_id"]
    resp = await send_callback(
        client, tokens, callback_body(order_id, kind, pid, callback_id, amount=TOTAL)
    )
    return resp


async def _to_await_capture(
    client: httpx.AsyncClient, tokens: Tokens, engine: AsyncEngine, runner: SagaRunner
) -> str:
    order_id = await _order(client, tokens)
    await drain(runner)
    assert (await _saga(engine, order_id))["step"] == "await_auth"
    assert (await _callback(client, tokens, engine, order_id, "authorized")).status_code == 200
    await drain(runner)
    assert (await _saga(engine, order_id))["step"] == "await_capture"
    return order_id


# ---------------------------------------------------------------- brief tests


async def test_happy_path_confirms_and_emits_event(
    client: httpx.AsyncClient, tokens: Tokens, engine: AsyncEngine, runner: SagaRunner, fake: Fake
) -> None:
    before = metric("saga_total", result="confirmed")
    order_id = await _to_await_capture(client, tokens, engine, runner)
    resp = await _callback(client, tokens, engine, order_id, "captured")
    assert resp.status_code == 200, resp.text

    saga = await _saga(engine, order_id)
    assert (saga["status"], saga["step"], saga["next_run_at"]) == ("COMPLETED", "done", None)
    assert await _order_status(engine, order_id) == ("CONFIRMED", None)
    assert await _events(engine, order_id) == ["order.created.v1", "order.confirmed.v1"]
    assert fake.names() == ["reserve", "authorize", "commit", "capture"]
    # Every command used the deterministic step key.
    assert [c.key for c in fake.calls] == [
        f"{order_id}:{s}" for s in ("reserve", "authorize", "commit", "capture")
    ]
    reserve = fake.calls[0].body
    assert reserve["customer_location"] == {"lat": 50.45, "lon": 30.52}
    assert sorted((ln["product_id"], ln["qty"]) for ln in reserve["lines"]) == [(P1, 2), (P2, 1)]
    assert fake.calls[1].body == {"order_id": order_id, "amount_cents": TOTAL}
    assert metric("saga_total", result="confirmed") == before + 1

    view = (await client.get(f"/orders/{order_id}", headers=tokens.user(USER))).json()
    assert view["order"]["status"] == "CONFIRMED"
    assert view["saga"]["status"] == "COMPLETED"
    assert [s["step"] for s in view["saga"]["steps"] if s["outcome"] == "succeeded"] == [
        "reserve",
        "authorize",
        "commit",
        "capture",
        "confirm",
    ]


async def test_authorize_500_compensates_release_cancel(
    client: httpx.AsyncClient,
    tokens: Tokens,
    engine: AsyncEngine,
    runner: SagaRunner,
    fake: Fake,
    clock: Clock,
) -> None:
    fake.overrides["authorize"] = respond(500)
    before = metric("saga_total", result="cancelled")
    order_id = await _order(client, tokens)
    assert await run_until_terminal(runner, engine, order_id, clock) == "CANCELLED"

    assert fake.names() == ["reserve"] + ["authorize"] * 5 + ["void", "release"]
    assert len({c.key for c in fake.calls if c.name == "authorize"}) == 1  # same key each retry
    assert await _order_status(engine, order_id) == ("CANCELLED", "internal_error")
    assert await _events(engine, order_id) == ["order.created.v1", "order.cancelled.v1"]
    assert list(fake.reservations.values()) == ["released"]
    assert metric("saga_total", result="cancelled") == before + 1
    outcomes = [
        (r["step"], r["outcome"])
        for r in await rows(
            engine,
            "SELECT step, outcome::text AS outcome FROM saga_steps WHERE order_id = :o ORDER BY id",
            o=order_id,
        )
    ]
    assert outcomes.count(("authorize", "retry")) == 4
    assert ("authorize", "failed") in outcomes


async def test_payment_deadline_30s_compensates(
    client: httpx.AsyncClient,
    tokens: Tokens,
    engine: AsyncEngine,
    runner: SagaRunner,
    fake: Fake,
    clock: Clock,
) -> None:
    order_id = await _order(client, tokens)
    await drain(runner)
    saga = await _saga(engine, order_id)
    assert saga["step"] == "await_auth"
    assert saga["next_run_at"] is not None  # the deadline

    clock.advance(29)
    assert await runner.run_once() == 0  # not yet
    clock.advance(1.5)
    await drain(runner)

    saga = await _saga(engine, order_id)
    assert (saga["status"], saga["step"]) == ("CANCELLED", "done")
    assert await _order_status(engine, order_id) == ("CANCELLED", "payment_timeout")
    assert fake.names() == ["reserve", "authorize", "void", "release"]


async def test_resume_after_crash_reuses_step_key(
    client: httpx.AsyncClient,
    tokens: Tokens,
    engine: AsyncEngine,
    executor: HookedExecutor,
    fake: Fake,
    clock: Clock,
) -> None:
    sessions = session_factory(engine)
    first = make_runner(sessions, executor, clock, owner="runner-1")
    order_id = await _order(client, tokens)

    async def crash(_cmd: Command, _res: StepResult) -> None:
        task = asyncio.current_task()
        assert task is not None
        task.cancel()  # killed after the HTTP call, before the persistence commit
        await asyncio.sleep(0)

    executor.hooks[Step.RESERVE] = crash
    task = asyncio.create_task(first.run_once())
    with pytest.raises(asyncio.CancelledError):
        await task
    saga = await _saga(engine, order_id)
    assert saga["step"] == "reserve" and saga["lease_owner"] == "runner-1"

    second = make_runner(sessions, executor, clock, owner="runner-2")
    assert await second.run_once() == 0  # the lease is still held
    clock.advance(61)
    await drain(second)

    reserves = [c for c in fake.calls if c.name == "reserve"]
    assert len(reserves) == 2
    assert reserves[0].key == reserves[1].key == f"{order_id}:reserve"
    assert len(fake.reservations) == 1  # the second call replayed the stored result
    saga = await _saga(engine, order_id)
    assert saga["step"] == "await_auth"
    assert saga["state"]["reservation_id"] == next(iter(fake.reservations))


async def test_commit_after_expiry_compensates(
    client: httpx.AsyncClient, tokens: Tokens, engine: AsyncEngine, runner: SagaRunner, fake: Fake
) -> None:
    fake.overrides["commit"] = respond(409, {"detail": "reservation_expired"})
    order_id = await _order(client, tokens)
    await drain(runner)
    await _callback(client, tokens, engine, order_id, "authorized")
    await drain(runner)

    saga = await _saga(engine, order_id)
    assert (saga["status"], saga["step"]) == ("CANCELLED", "done")
    assert await _order_status(engine, order_id) == ("CANCELLED", "reservation_expired")
    assert fake.names() == ["reserve", "authorize", "commit", "void", "release"]
    assert await _events(engine, order_id) == ["order.created.v1", "order.cancelled.v1"]


async def test_duplicate_callback_single_capture(
    client: httpx.AsyncClient, tokens: Tokens, engine: AsyncEngine, runner: SagaRunner, fake: Fake
) -> None:
    order_id = await _order(client, tokens)
    await drain(runner)
    pid = (await _saga(engine, order_id))["state"]["payment_id"]
    auth = callback_body(order_id, "authorized", pid)
    assert (await send_callback(client, tokens, auth)).status_code == 200
    dup = await send_callback(client, tokens, auth)  # byte-identical redelivery
    assert dup.status_code == 200 and dup.json() == {"status": "duplicate"}
    await drain(runner)

    captured = callback_body(order_id, "captured", pid)
    assert (await send_callback(client, tokens, captured)).status_code == 200
    assert (await send_callback(client, tokens, captured)).json() == {"status": "duplicate"}
    await drain(runner)

    assert fake.names().count("capture") == 1
    assert fake.names().count("commit") == 1
    assert await _events(engine, order_id) == ["order.created.v1", "order.confirmed.v1"]
    assert await scalar(engine, "SELECT count(*) FROM processed_callbacks") == 2


async def test_parallel_post_orders_same_key_one_saga(
    client: httpx.AsyncClient, tokens: Tokens, engine: AsyncEngine
) -> None:
    key = str(uuid.uuid4())
    a, b = await asyncio.gather(
        post_order(client, tokens, USER, LINES, key=key),
        post_order(client, tokens, USER, LINES, key=key),
    )
    assert a.status_code == b.status_code == 202
    assert a.json() == b.json()
    assert await scalar(engine, "SELECT count(*) FROM sagas") == 1
    assert await scalar(engine, "SELECT count(*) FROM orders") == 1
    assert (
        await scalar(engine, "SELECT count(*) FROM outbox WHERE routing_key = 'order.created.v1'")
        == 1
    )


async def test_bad_hmac_401(
    client: httpx.AsyncClient, tokens: Tokens, engine: AsyncEngine, runner: SagaRunner
) -> None:
    order_id = await _order(client, tokens)
    await drain(runner)
    body = callback_body(order_id, "authorized")
    resp = await send_callback(client, tokens, body, key="wrong-key")
    assert resp.status_code == 401
    tampered = await send_callback(client, tokens, body, signature="0" * 64)
    assert tampered.status_code == 401
    assert await scalar(engine, "SELECT count(*) FROM processed_callbacks") == 0
    assert (await _saga(engine, order_id))["step"] == "await_auth"


# ---------------------------------------------------------------- extra saga tests


async def test_stale_step_result_after_callback_is_noop(
    client: httpx.AsyncClient,
    tokens: Tokens,
    engine: AsyncEngine,
    runner: SagaRunner,
    executor: HookedExecutor,
    fake: Fake,
) -> None:
    """The authorized webhook beats the 202: the runner's late AUTHORIZE result is a no-op."""
    order_id = await _order(client, tokens)

    async def webhook_first(_cmd: Command, res: StepResult) -> None:
        assert isinstance(res, StepSucceeded)
        pid = str(res.payment_id)
        body = callback_body(order_id, "authorized", pid)
        assert (await send_callback(client, tokens, body)).status_code == 200

    executor.hooks[Step.AUTHORIZE] = webhook_first
    await drain(runner)

    saga = await _saga(engine, order_id)
    assert saga["step"] == "await_capture"  # COMMIT + CAPTURE ran after the stale result
    assert fake.names() == ["reserve", "authorize", "commit", "capture"]
    stale = await rows(
        engine,
        "SELECT step, detail FROM saga_steps WHERE order_id = :o AND detail ? 'stale'",
        o=order_id,
    )
    assert [r["step"] for r in stale] == ["authorize"]


async def test_reservation_expired_event_compensates(
    client: httpx.AsyncClient,
    tokens: Tokens,
    engine: AsyncEngine,
    runner: SagaRunner,
    fake: Fake,
    clock: Clock,
) -> None:
    order_id = await _order(client, tokens)
    await drain(runner)
    rid = (await _saga(engine, order_id))["state"]["reservation_id"]
    handler = reservation_expired_handler(clock)
    envelope = EventEnvelope[ReservationExpiredV1](
        type="reservation.expired",
        version=1,
        aggregate_id=uuid.UUID(order_id),
        aggregate_seq=1,
        producer="catalog",
        payload=ReservationExpiredV1(reservation_id=uuid.UUID(rid), order_id=uuid.UUID(order_id)),
    )
    async with session_factory(engine)() as session, session.begin():
        await handler(session, envelope)
    await drain(runner)
    assert await _order_status(engine, order_id) == ("CANCELLED", "reservation_expired")
    assert fake.names() == ["reserve", "authorize", "void", "release"]


async def _cancel_by_timeout(
    client: httpx.AsyncClient,
    tokens: Tokens,
    engine: AsyncEngine,
    runner: SagaRunner,
    clock: Clock,
) -> str:
    order_id = await _order(client, tokens)
    await drain(runner)
    clock.advance(31)
    await drain(runner)
    assert (await _saga(engine, order_id))["status"] == "CANCELLED"
    return order_id


async def test_late_capture_after_cancel_refunds_without_second_cancel_event(
    client: httpx.AsyncClient,
    tokens: Tokens,
    engine: AsyncEngine,
    runner: SagaRunner,
    fake: Fake,
    clock: Clock,
) -> None:
    order_id = await _cancel_by_timeout(client, tokens, engine, runner, clock)
    cancelled_before = metric("saga_total", result="cancelled")

    assert (await _callback(client, tokens, engine, order_id, "captured")).status_code == 200
    saga = await _saga(engine, order_id)
    assert (saga["status"], saga["step"]) == ("COMPENSATING", "refund")
    assert (await _order_status(engine, order_id))[0] == "CANCELLED"  # stays cancelled

    await drain(runner)
    saga = await _saga(engine, order_id)
    assert (saga["status"], saga["step"]) == ("CANCELLED", "done")
    assert fake.names()[-1] == "refund"
    refund = fake.calls[-1]
    assert refund.key == f"{order_id}:refund" and refund.body == {"amount_cents": TOTAL}
    assert await _events(engine, order_id) == ["order.created.v1", "order.cancelled.v1"]
    assert metric("saga_total", result="cancelled") == cancelled_before
    assert await _order_status(engine, order_id) == ("CANCELLED", "payment_timeout")


async def test_skipped_refund_is_recorded_counted_and_listed(
    client: httpx.AsyncClient,
    tokens: Tokens,
    engine: AsyncEngine,
    runner: SagaRunner,
    fake: Fake,
    clock: Clock,
) -> None:
    order_id = await _cancel_by_timeout(client, tokens, engine, runner, clock)
    fake.overrides["refund"] = respond(409, {"detail": "illegal_transition"})
    before = metric("saga_compensation_skipped_total", step="refund")

    await _callback(client, tokens, engine, order_id, "captured")
    await drain(runner)

    saga = await _saga(engine, order_id)
    assert (saga["status"], saga["step"]) == ("CANCELLED", "done")
    skipped = await rows(
        engine,
        "SELECT step FROM saga_steps WHERE order_id = :o AND outcome = 'skipped'",
        o=order_id,
    )
    assert [r["step"] for r in skipped] == ["refund"]
    assert metric("saga_compensation_skipped_total", step="refund") == before + 1
    listed = await client.get(
        "/admin/sagas", params={"skipped": "true"}, headers=tokens.service("admin:saga")
    )
    assert listed.status_code == 200
    assert [(s["order_id"], s["skipped_steps"]) for s in listed.json()] == [(order_id, ["refund"])]


async def test_refund_without_payment_id_looks_payment_up(
    client: httpx.AsyncClient,
    tokens: Tokens,
    engine: AsyncEngine,
    runner: SagaRunner,
    fake: Fake,
    clock: Clock,
) -> None:
    """VOID 409 (already captured) before any callback gave the payment id -> lookup + REFUND."""
    fake.overrides["authorize"] = respond(500)
    fake.overrides["void"] = respond(409, {"detail": "payment_captured"})
    order_id = await _order(client, tokens)
    pid = str(uuid.uuid4())
    fake.payments[pid] = {"order_id": order_id, "status": "captured"}

    assert await run_until_terminal(runner, engine, order_id, clock) == "CANCELLED"
    assert fake.names()[-4:] == ["void", "lookup", "refund", "release"]
    assert fake.calls[-2].path == f"/payments/{pid}/refund"
    assert await _order_status(engine, order_id) == ("CANCELLED", "internal_error")
