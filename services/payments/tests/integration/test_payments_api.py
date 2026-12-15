import asyncio
import json
import random
import uuid

import httpx
import pytest
from opentelemetry import context as otel_context
from opentelemetry import propagate, trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from payments.processor import process_batch
from payments_support import authorize, post, rows, running_app, scalar
from shopflow_common.auth import ServiceTokenClient
from shopflow_common.http import hmac
from shopflow_common.outbox import OutboxRelay, WebhookSink
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

pytestmark = pytest.mark.integration


async def run_processor(app) -> int:
    """One processor pass with chaos latency from the live config (zero unless a test set it)."""
    return await process_batch(app.state.sessions, app.state.chaos, random.Random(1), batch=50)


async def get(client, tokens, pid: str) -> dict:
    r = await client.get(f"/payments/{pid}", headers=tokens.header("payments:read"))
    assert r.status_code == 200, r.text
    return r.json()


async def authorized_payment(client, tokens, app, amount: int = 1000) -> dict:
    r = await authorize(client, tokens, amount=amount)
    assert r.status_code == 202, r.text
    await run_processor(app)
    pid = r.json()["payment_id"]
    assert (await get(client, tokens, pid))["status"] == "authorized"
    return r.json()


async def captured_payment(client, tokens, app, amount: int = 1000) -> dict:
    p = await authorized_payment(client, tokens, app, amount)
    assert (await post(client, tokens, f"/payments/{p['payment_id']}/capture")).status_code == 202
    await run_processor(app)
    assert (await get(client, tokens, p["payment_id"]))["status"] == "captured"
    return p


async def test_authorize_idempotent(client, tokens, engine):
    order = uuid.uuid4()
    r1 = await authorize(client, tokens, order, idem="k1")
    assert r1.status_code == 202
    assert set(r1.json()) == {"payment_id", "order_id", "status"}
    assert r1.json()["status"] == "pending"
    r2 = await authorize(client, tokens, order, idem="k1")  # same key: stored response
    assert r2.status_code == 202 and r2.json() == r1.json()
    assert r2.headers["idempotent-replayed"] == "true"
    r3 = await authorize(client, tokens, order, idem="k2")  # new key, same order: same payment
    assert r3.json()["payment_id"] == r1.json()["payment_id"]
    assert await scalar(engine, "SELECT count(*) FROM payments") == 1
    assert await scalar(engine, "SELECT count(*) FROM payment_ops") == 1
    # same key, different body -> 422
    r4 = await authorize(client, tokens, order, amount=5, idem="k1")
    assert r4.status_code == 422


async def test_write_requires_scope_and_idempotency_key(client, tokens):
    body = {"order_id": str(uuid.uuid4()), "amount_cents": 5}
    r = await client.post(
        "/payments/authorize",
        json=body,
        headers={**tokens.header("payments:read"), "Idempotency-Key": "x"},
    )
    assert r.status_code == 403
    r = await client.post("/payments/authorize", json=body, headers=tokens.write())
    assert r.status_code == 400
    r = await client.post("/payments/authorize", json=body, headers={"Idempotency-Key": "x"})
    assert r.status_code == 401


async def test_get_scopes_and_lookup_by_order(client, tokens):
    order = uuid.uuid4()
    pid = (await authorize(client, tokens, order, amount=777)).json()["payment_id"]
    p = await get(client, tokens, pid)
    assert p == {
        "id": pid,
        "order_id": str(order),
        "amount_cents": 777,
        "captured_cents": 0,
        "refunded_cents": 0,
        "status": "pending",
    }
    r = await client.get("/payments", params={"order_id": str(order)}, headers=tokens.write())
    assert r.status_code == 200 and r.json()["id"] == pid
    assert (
        await client.get(f"/payments/{pid}", headers=tokens.header("orders:read"))
    ).status_code == 403
    assert (
        await client.get(f"/payments/{uuid.uuid4()}", headers=tokens.write())
    ).status_code == 404


async def test_processor_emits_signed_callback_row(client, tokens, app, engine):
    r = await authorize(client, tokens, amount=1234)
    pid, order = r.json()["payment_id"], r.json()["order_id"]
    assert await run_processor(app) == 1
    (row,) = await rows(engine, "SELECT sink, routing_key, body, aggregate_id FROM outbox")
    assert row["sink"] == "webhook" and row["routing_key"] == "payment.callback.v1"
    body = row["body"]
    assert body["type"] == "payment.callback" and body["producer"] == "payments"
    assert body["aggregate_id"] == order
    assert body["payload"] == {
        "callback_id": body["message_id"],
        "payment_id": pid,
        "order_id": order,
        "kind": "authorized",
        "amount_cents": 1234,
    }
    assert await scalar(engine, "SELECT state FROM payment_ops") == "done"


async def test_callback_row_continues_the_trace_of_the_queuing_request(client, tokens, app, engine):
    # The saga step calls authorize inside its trace; the processor runs much later, outside
    # any request, and must emit the callback row in that same trace (spec: one saga trace).
    # The context travels both ways a real call carries it: attached in-process, and as the
    # traceparent header the orders runner's instrumented httpx client sends. Header-only
    # server instrumentation (FastAPI's native telemetry, live whenever an earlier test in
    # the process installed an SDK tracer provider) would otherwise open a new root trace.
    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    traceparent = f"00-{trace_id}-00f067aa0ba902b7-01"
    ctx = propagate.extract({"traceparent": traceparent})
    token = otel_context.attach(ctx)
    try:
        r = await client.post(
            "/payments/authorize",
            json={"order_id": str(uuid.uuid4()), "amount_cents": 1000},
            headers={
                **tokens.write(),
                "Idempotency-Key": str(uuid.uuid4()),
                "traceparent": traceparent,
            },
        )
        assert r.status_code == 202, r.text
    finally:
        otel_context.detach(token)
    assert trace_id in await scalar(engine, "SELECT traceparent FROM payment_ops")
    assert await run_processor(app) == 1
    (row,) = await rows(engine, "SELECT headers FROM outbox WHERE sink = 'webhook'")
    assert row["headers"]["traceparent"].split("-")[1] == trace_id


async def test_disabled_telemetry_opens_no_spans_even_with_a_global_provider(
    client, tokens, monkeypatch
):
    # The app is built with TELEMETRY_ENABLED=false; another component's SDK provider in the
    # same process (patched in, not installed: that is once per process) must not revive
    # FastAPI's native request spans.
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(trace, "get_tracer_provider", lambda: provider)
    assert (await authorize(client, tokens)).status_code == 202
    spans = exporter.get_finished_spans()
    assert [s.name for s in spans if s.kind == trace.SpanKind.SERVER] == []
    assert [s.name for s in spans if s.instrumentation_scope.name == "fastapi"] == []


async def test_callback_signature_valid(client, tokens, app, engine):
    await authorize(client, tokens)
    await run_processor(app)
    seen: list[httpx.Request] = []

    def orders(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200)

    def identity(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"access_token": "svc-token", "expires_in": 900})

    tc = ServiceTokenClient(
        "http://id/token",
        "payments",
        "s",
        ["orders:callback"],
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(identity)),
    )
    sink = WebhookSink(
        "http://orders/cb", b"test-hmac-key", tc, transport=httpx.MockTransport(orders)
    )
    relay = OutboxRelay({"webhook": sink, "amqp": sink}, app.state.sessions, service="payments")
    try:
        assert await relay.run_once() == 1
    finally:
        await relay.close()
    (req,) = seen
    assert hmac.verify_headers(req.content, dict(req.headers), b"test-hmac-key")
    assert req.headers["authorization"] == "Bearer svc-token"
    assert json.loads(req.content)["type"] == "payment.callback"


async def test_capture_twice_single_capture(client, tokens, app, engine):
    p = await authorized_payment(client, tokens, app)
    pid = p["payment_id"]
    r1 = await post(client, tokens, f"/payments/{pid}/capture", idem="c1")
    assert r1.status_code == 202
    r1b = await post(client, tokens, f"/payments/{pid}/capture", idem="c1")  # same key
    assert r1b.status_code == 202 and r1b.headers["idempotent-replayed"] == "true"
    r2 = await post(client, tokens, f"/payments/{pid}/capture", idem="c2")  # other key, pending op
    assert r2.status_code == 202
    assert await scalar(engine, "SELECT count(*) FROM payment_ops WHERE op='capture'") == 1
    await run_processor(app)
    r3 = await post(client, tokens, f"/payments/{pid}/capture", idem="c3")  # after capture
    assert r3.status_code == 200 and r3.json()["status"] == "captured"
    assert await scalar(engine, "SELECT count(*) FROM payment_ops WHERE op='capture'") == 1
    assert (await get(client, tokens, pid))["captured_cents"] == 1000
    assert (
        await scalar(engine, "SELECT count(*) FROM outbox WHERE sink='webhook'") == 2
    )  # auth+capture


async def test_capture_rules(client, tokens, app):
    r = await authorize(client, tokens)
    pid = r.json()["payment_id"]
    resp = await post(client, tokens, f"/payments/{pid}/capture")
    assert resp.status_code == 409 and resp.json()["detail"] == "not_authorized"
    await run_processor(app)
    assert (
        await post(client, tokens, f"/payments/{pid}/capture", {"amount_cents": 2000})
    ).status_code == 422
    assert (
        await post(client, tokens, f"/payments/{pid}/capture", {"amount_cents": 400})
    ).status_code == 202
    await run_processor(app)
    p = await get(client, tokens, pid)
    assert (p["status"], p["captured_cents"]) == ("captured", 400)
    voided = (await authorize(client, tokens)).json()["payment_id"]
    await run_processor(app)
    assert (await post(client, tokens, f"/payments/{voided}/void")).status_code == 200
    assert (await post(client, tokens, f"/payments/{voided}/capture")).status_code == 409
    assert (await post(client, tokens, f"/payments/{uuid.uuid4()}/capture")).status_code == 404


async def test_refund_cannot_exceed_capture(client, tokens, app, engine):
    p = await captured_payment(client, tokens, app, 1000)
    pid = p["payment_id"]
    r = await post(client, tokens, f"/payments/{pid}/refund", {"amount_cents": 1001})
    assert r.status_code == 422 and r.json()["detail"] == "refund_exceeds_capture"
    r = await post(client, tokens, f"/payments/{pid}/refund", {"amount_cents": 600})
    assert r.status_code == 200 and r.json()["status"] == "captured"
    r = await post(client, tokens, f"/payments/{pid}/refund", {"amount_cents": 401})
    assert r.status_code == 422
    r = await post(client, tokens, f"/payments/{pid}/refund", {"amount_cents": 400})
    assert r.status_code == 200 and r.json()["status"] == "refunded"
    assert (await get(client, tokens, pid))["refunded_cents"] == 1000
    events = await rows(
        engine, "SELECT sink, routing_key FROM outbox WHERE routing_key LIKE 'payment.refunded%'"
    )
    assert events == [{"sink": "amqp", "routing_key": "payment.refunded.v1"}] * 2
    # The DB CHECK is the backstop behind the application rule.
    with pytest.raises(IntegrityError):
        async with engine.begin() as conn:
            await conn.execute(
                text("UPDATE payments SET refunded_cents = captured_cents + 1 WHERE id = :i"),
                {"i": pid},
            )


async def test_refund_requires_capture(client, tokens, app):
    p = await authorized_payment(client, tokens, app)
    r = await post(client, tokens, f"/payments/{p['payment_id']}/refund", {"amount_cents": 1})
    assert r.status_code == 409


async def test_void_authorized_releases_hold_and_captured_conflicts(client, tokens, app):
    p = await authorized_payment(client, tokens, app)
    pid = p["payment_id"]
    r = await post(client, tokens, f"/payments/{pid}/void")
    assert r.status_code == 200 and r.json()["status"] == "voided"
    assert (await post(client, tokens, f"/payments/{pid}/void")).json()["status"] == "voided"
    c = await captured_payment(client, tokens, app)
    r = await post(client, tokens, f"/payments/{c['payment_id']}/void")
    assert r.status_code == 409 and r.json()["detail"] == "use_refund"


async def test_void_while_pending_results_voided(client, tokens, app, engine):
    r = await authorize(client, tokens)
    pid = r.json()["payment_id"]
    v = await post(client, tokens, f"/payments/{pid}/void")
    assert v.status_code == 200 and v.json()["status"] == "void_requested"
    await run_processor(app)  # the processor finishes: result is voided, not authorized
    assert (await get(client, tokens, pid))["status"] == "voided"
    (cb,) = await rows(engine, "SELECT body FROM outbox WHERE sink='webhook'")
    assert cb["body"]["payload"]["kind"] == "voided"
    assert (await post(client, tokens, f"/payments/{pid}/void")).status_code == 200


async def test_void_by_order_without_payment_creates_tombstone_and_blocks_authorize(
    client, tokens, app, engine
):
    order = uuid.uuid4()
    r = await post(client, tokens, f"/payments/by-order/{order}/void")
    assert r.status_code == 200 and r.json()["status"] == "voided"
    a = await authorize(client, tokens, order, amount=999)
    assert a.status_code == 200 and a.json()["status"] == "voided"
    assert await scalar(engine, "SELECT count(*) FROM payment_ops") == 0  # nothing to charge
    assert await run_processor(app) == 0
    # void-by-order with an existing pending payment behaves like void
    o2 = uuid.uuid4()
    await authorize(client, tokens, o2)
    r = await post(client, tokens, f"/payments/by-order/{o2}/void")
    assert r.json()["status"] == "void_requested"


async def test_fail_authorize_500_stores_nothing(client, tokens, app, engine):
    await app.state.chaos.update({"fail_authorize": True})
    r = await authorize(client, tokens, idem="fa")
    assert r.status_code == 500
    assert await scalar(engine, "SELECT count(*) FROM payments") == 0
    assert await scalar(engine, "SELECT count(*) FROM idempotency_keys") == 0
    await app.state.chaos.update({"fail_authorize": False})
    assert (await authorize(client, tokens, idem="fa")).status_code == 202


async def test_error_rate_chaos_500_before_any_work(client, tokens, app, engine):
    await app.state.chaos.update({"error_rate": 1.0})
    r = await authorize(client, tokens)
    assert r.status_code == 500
    assert await scalar(engine, "SELECT count(*) FROM payments") == 0
    assert await scalar(engine, "SELECT count(*) FROM idempotency_keys") == 0


async def test_timeout_chaos_commits_then_hangs(client, tokens, app, engine):
    await app.state.chaos.update({"timeout_rate": 1.0})
    order = uuid.uuid4()
    task = asyncio.create_task(authorize(client, tokens, order, idem="t1"))
    for _ in range(100):
        if await scalar(engine, "SELECT count(*) FROM payment_ops") == 1:
            break
        await asyncio.sleep(0.02)
    assert await scalar(engine, "SELECT count(*) FROM payment_ops") == 1  # already committed
    assert not task.done()  # ... but the caller is still waiting
    resp = await task  # hang is 0.6 s in tests (60 s in production)
    assert resp.status_code == 202
    await app.state.chaos.update({"timeout_rate": 0.0})
    replay = await authorize(client, tokens, order, idem="t1")  # retry after the "timeout"
    assert replay.json()["payment_id"] == resp.json()["payment_id"]


async def test_latency_chaos_delays_response(client, tokens, app):
    await app.state.chaos.update({"latency_p50_ms": 300, "latency_p99_ms": 300})
    loop = asyncio.get_running_loop()
    t0 = loop.time()
    assert (await authorize(client, tokens)).status_code == 202
    assert loop.time() - t0 >= 0.25


async def test_chaos_admin_requires_scope(client, tokens):
    assert (await client.get("/admin/chaos")).status_code == 401
    assert (await client.get("/admin/chaos", headers=tokens.write())).status_code == 403
    assert (
        await client.put("/admin/chaos", json={"error_rate": 0.5}, headers=tokens.write())
    ).status_code == 403


async def test_chaos_admin_get_put_partial_and_validation(client, tokens):
    h = tokens.header("admin:chaos", sub="ops")
    base = (await client.get("/admin/chaos", headers=h)).json()
    assert base["error_rate"] == 0 and base["fail_authorize"] is False
    r = await client.put(
        "/admin/chaos",
        json={"error_rate": 0.25, "latency_p50_ms": 10, "latency_p99_ms": 50},
        headers=h,
    )
    assert r.status_code == 200 and r.json()["error_rate"] == 0.25
    r = await client.put("/admin/chaos", json={"fail_authorize": True}, headers=h)  # partial
    got = r.json()
    assert (
        got["fail_authorize"] is True and got["error_rate"] == 0.25 and got["latency_p99_ms"] == 50
    )
    assert (await client.get("/admin/chaos", headers=h)).json() == got
    for bad in ({"error_rate": 1.5}, {"latency_p99_ms": 5}, {"bogus": 1}, {"timeout_rate": -1}):
        assert (await client.put("/admin/chaos", json=bad, headers=h)).status_code == 422
    assert (await client.get("/admin/chaos", headers=h)).json() == got  # unchanged by failures
    await client.put(
        "/admin/chaos",
        json={"error_rate": 0, "fail_authorize": False, "latency_p50_ms": 0, "latency_p99_ms": 0},
        headers=h,
    )


async def test_api_start_resets_chaos_to_the_env_baseline(client, tokens, app, settings):
    h = tokens.header("admin:chaos", sub="ops")
    r = await client.put("/admin/chaos", json={"fail_authorize": True}, headers=h)
    assert r.json()["fail_authorize"] is True  # runtime override in the shared row

    # A (re)started api with CHAOS_ERROR_RATE=0.5 in its env: the env wins, the override is gone.
    restarted = settings.model_copy(update={"chaos_error_rate": 0.5})
    async with running_app(restarted, tokens) as app2:
        transport = httpx.ASGITransport(app=app2)
        async with httpx.AsyncClient(transport=transport, base_url="http://payments") as c2:
            got = (await c2.get("/admin/chaos", headers=h)).json()
    assert got["error_rate"] == 0.5 and got["fail_authorize"] is False
    # Same row for every reader (the worker included): the first api's store sees it too.
    assert (await app.state.chaos.get()).error_rate == 0.5
    await app.state.chaos.update({"error_rate": 0.0})


async def test_capture_of_voided_between_request_and_processor_emits_failed(
    client, tokens, app, engine
):
    p = await authorized_payment(client, tokens, app)
    pid = p["payment_id"]
    await post(client, tokens, f"/payments/{pid}/capture")
    await post(client, tokens, f"/payments/{pid}/void")
    await run_processor(app)
    assert (await get(client, tokens, pid))["status"] == "voided"
    assert await scalar(engine, "SELECT state FROM payment_ops WHERE op='capture'") == "failed"
    kinds = [
        r["body"]["payload"]["kind"]
        for r in await rows(engine, "SELECT body FROM outbox WHERE sink='webhook' ORDER BY id")
    ]
    assert kinds == ["authorized", "failed"]


async def test_concurrent_processors_apply_each_op_once(client, tokens, app, engine):
    for _ in range(8):
        await authorize(client, tokens)
    results = await asyncio.gather(*(run_processor(app) for _ in range(3)))
    assert sum(results) == 8
    assert await scalar(engine, "SELECT count(*) FROM outbox WHERE sink='webhook'") == 8
