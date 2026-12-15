import asyncio
import uuid

import pytest
from gateway.domain.ratelimit import hit
from gateway.main import create_app
from gateway.metrics import RATELIMIT_ERRORS
from gateway.settings import RateLimitOverride
from gateway_support import ORDER_BODY, UPSTREAMS, client_for, make_settings, verifier

pytestmark = pytest.mark.integration


async def test_sliding_window_101st_request_429(redis):
    for i in range(100):
        d = await hit(redis, "rl:u1:all", 100, 60)
        assert d.allowed and d.remaining == 99 - i
    d = await hit(redis, "rl:u1:all", 100, 60)
    assert not d.allowed and d.remaining == 0
    assert 1 <= d.retry_after <= 60
    assert await redis.zcard("rl:u1:all") == 100  # rejected hits are not logged
    assert 0 < await redis.pttl("rl:u1:all") <= 60_000


async def test_window_slides_old_entries_expire(redis):
    now = 5_000_000
    for _ in range(3):
        assert (await hit(redis, "rl:s", 3, 60, now_ms=now)).allowed
    blocked = await hit(redis, "rl:s", 3, 60, now_ms=now + 59_500)
    assert not blocked.allowed and blocked.retry_after == 1  # 500 ms left -> ceil to 1
    assert (await hit(redis, "rl:s", 3, 60, now_ms=now + 60_000)).allowed


async def test_same_millisecond_hits_are_all_counted(redis):
    for _ in range(5):
        assert (await hit(redis, "rl:ms", 10, 60, now_ms=7_000_000)).allowed
    assert await redis.zcard("rl:ms") == 5
    # Concurrent burst against the real Redis clock: exactly `limit` admitted.
    results = await asyncio.gather(*(hit(redis, "rl:burst", 10, 60) for _ in range(30)))
    assert sum(d.allowed for d in results) == 10
    assert await redis.zcard("rl:burst") == 10


async def test_rate_limit_shared_across_two_app_instances(redis_url, redis, keys, clock, mock):
    route = mock.get(UPSTREAMS["catalog"] + "/products").respond(200, json=[])
    auth = keys.auth()
    a = create_app(make_settings(redis_url), verifier(keys), clock=clock)
    b = create_app(make_settings(redis_url), verifier(keys), clock=clock)
    async with (
        a.router.lifespan_context(a),
        b.router.lifespan_context(b),
        client_for(a) as ca,
        client_for(b) as cb,
    ):
        for i in range(100):
            r = await (ca if i % 2 else cb).get("/products?ids=x", headers=auth)
            assert r.status_code == 200, (i, r.text)
        ra = await ca.get("/products?ids=x", headers=auth)
        rb = await cb.get("/products?ids=x", headers=auth)
    assert ra.status_code == rb.status_code == 429
    assert route.call_count == 100


async def test_11th_post_orders_429(client, keys, mock):
    route = mock.post(UPSTREAMS["orders"] + "/orders").respond(202, json={"id": "x"})
    auth = keys.auth()
    for i in range(10):
        r = await client.post(
            "/orders", json=ORDER_BODY, headers={**auth, "Idempotency-Key": f"k{i}"}
        )
        assert r.status_code == 202, r.text
    r = await client.post("/orders", json=ORDER_BODY, headers={**auth, "Idempotency-Key": "k10"})
    assert r.status_code == 429
    assert r.json()["error"] == "rate_limited"
    assert int(r.headers["Retry-After"]) >= 1
    assert r.headers["X-RateLimit-Remaining"] == "0"
    assert route.call_count == 10
    # Other routes of the same user still pass (only the POST /orders bucket is full) ...
    mock.get(UPSTREAMS["orders"] + "/orders").respond(200, json=[])
    assert (await client.get("/orders", headers=auth)).status_code == 200
    # ... and another user is unaffected.
    other = keys.auth()
    r = await client.post("/orders", json=ORDER_BODY, headers={**other, "Idempotency-Key": "k"})
    assert r.status_code == 202


async def test_rate_limit_override_raises_limits_for_one_user_only(
    redis_url, redis, keys, clock, mock
):
    route = mock.post(UPSTREAMS["orders"] + "/orders").respond(202, json={"id": "x"})
    mock.get(UPSTREAMS["orders"] + "/orders").respond(200, json=[])
    loader = str(uuid.uuid4())
    settings = make_settings(redis_url).model_copy(
        update={
            "rate_limit_overrides": {
                loader: RateLimitOverride(all=40, post_orders=25),
            }
        }
    )
    app = create_app(settings, verifier(keys), clock=clock)
    loader_auth = keys.auth(loader)
    other_auth = keys.auth()

    async def post(auth: dict[str, str], key: str) -> int:
        r = await c.post("/orders", json=ORDER_BODY, headers={**auth, "Idempotency-Key": key})
        return r.status_code

    async with app.router.lifespan_context(app), client_for(app) as c:
        assert [await post(loader_auth, f"l{i}") for i in range(25)] == [202] * 25
        assert await post(loader_auth, "l25") == 429  # its own post_orders override is 25
        for _ in range(14):  # 26 requests so far; the all-routes override is 40
            assert (await c.get("/orders", headers=loader_auth)).status_code == 200
        assert (await c.get("/orders", headers=loader_auth)).status_code == 429
        # Everyone else keeps the defaults (10 POST /orders per window).
        assert [await post(other_auth, f"o{i}") for i in range(10)] == [202] * 10
        assert await post(other_auth, "o10") == 429
    assert route.call_count == 35


async def test_429_has_retry_after_at_least_1(client, keys, mock):
    mock.get(UPSTREAMS["catalog"] + "/products").respond(200, json=[])
    auth = keys.auth()
    for _ in range(100):
        assert (await client.get("/products?ids=x", headers=auth)).status_code == 200
    r = await client.get("/products?ids=x", headers=auth)
    assert r.status_code == 429
    assert int(r.headers["Retry-After"]) >= 1


async def test_unauthenticated_per_ip_limit(app, mock):
    route = mock.post(UPSTREAMS["identity"] + "/auth/login").respond(401, json={})
    async with client_for(app, peer="198.51.100.1") as c, client_for(app, "198.51.100.2") as d:
        for _ in range(100):
            assert (await c.post("/auth/login", json={})).status_code == 401
        r = await c.post("/auth/login", json={})
        assert r.status_code == 429 and int(r.headers["Retry-After"]) >= 1
        # Spoofed X-Forwarded-For does not move the caller to a fresh bucket.
        r = await c.post("/auth/login", json={}, headers={"X-Forwarded-For": "1.2.3.4"})
        assert r.status_code == 429
        assert (await d.post("/auth/login", json={})).status_code == 401
    assert route.call_count == 101


async def test_redis_down_fails_open_and_counts(keys, clock, mock):
    route = mock.get(UPSTREAMS["catalog"] + f"/products/{uuid.UUID(int=1)}").respond(
        200, json={"id": "p"}
    )
    settings = make_settings("redis://127.0.0.1:1/0")  # nothing listens there
    app = create_app(settings, verifier(keys), clock=clock)
    before = RATELIMIT_ERRORS._value.get()
    async with app.router.lifespan_context(app), client_for(app) as c:
        r = await c.get(f"/products/{uuid.UUID(int=1)}", headers=keys.auth())
        assert r.status_code == 200
        details = (await c.get("/health/details")).json()
    assert route.call_count == 1
    assert RATELIMIT_ERRORS._value.get() >= before + 1
    assert details["redis"] == "down"
