import uuid

import httpx
import pytest
from gateway_support import ORDER_BODY, UPSTREAMS, client_for

pytestmark = pytest.mark.integration

PROTECTED = [
    ("GET", "/orders"),
    ("POST", "/orders"),
    ("GET", f"/orders/{uuid.uuid4()}"),
    ("GET", "/products?ids=x"),
    ("GET", f"/products/{uuid.uuid4()}"),
    ("GET", f"/me/orders/{uuid.uuid4()}"),
]


@pytest.mark.parametrize(("method", "path"), PROTECTED)
async def test_invalid_or_expired_token_401(client, keys, mock, method, path):
    upstream = mock.route(host__in=("orders.test", "catalog.test", "payments.test")).respond(200)
    bad = [
        {},
        {"Authorization": "Bearer not-a-jwt"},
        {"Authorization": f"Bearer {keys.token(ttl=-3600)}"},  # expired beyond leeway
        {"Authorization": f"Basic {keys.token()}"},
    ]
    for headers in bad:
        r = await client.request(method, path, headers=headers, json=ORDER_BODY)
        assert r.status_code == 401, (headers, r.status_code)
        assert r.headers["www-authenticate"] == "Bearer"
    service = {"Authorization": f"Bearer {keys.token(token_type='service')}"}
    r = await client.request(method, path, headers=service, json=ORDER_BODY)
    assert r.status_code == 403  # a service token is not a user
    assert upstream.call_count == 0


async def test_auth_routes_work_without_token(client, mock):
    reg = mock.post(UPSTREAMS["identity"] + "/auth/register").respond(
        201, json={"id": "u", "email": "a@b.co"}
    )
    login = mock.post(UPSTREAMS["identity"] + "/auth/login").respond(
        200, json={"access_token": "t", "refresh_token": "r"}
    )
    r = await client.post("/auth/register", json={"email": "a@b.co", "password": "pw-123456"})
    assert r.status_code == 201 and r.json()["email"] == "a@b.co"
    r = await client.post("/auth/login", json={"email": "a@b.co", "password": "pw-123456"})
    assert r.status_code == 200 and r.json()["access_token"] == "t"
    assert reg.call_count == login.call_count == 1
    assert reg.calls.last.request.content == b'{"email":"a@b.co","password":"pw-123456"}'


async def test_xff_is_appended_not_trusted_on_auth_proxy(client, mock):
    route = mock.post(UPSTREAMS["identity"] + "/auth/login").respond(200, json={})
    await client.post("/auth/login", json={}, headers={"X-Forwarded-For": "1.2.3.4"})
    assert route.calls.last.request.headers["x-forwarded-for"] == "1.2.3.4, 203.0.113.9"
    await client.post("/auth/login", json={})
    assert route.calls.last.request.headers["x-forwarded-for"] == "203.0.113.9"


async def test_client_internal_headers_not_forwarded(client, keys, mock):
    route = mock.post(UPSTREAMS["orders"] + "/orders").respond(
        202, json={"id": "o"}, headers={"X-Upstream": "yes", "Connection": "close"}
    )
    auth = keys.auth()
    r = await client.post(
        "/orders?trace=1",
        json=ORDER_BODY,
        headers={
            **auth,
            "Idempotency-Key": "idem-1",
            "X-Signature": "forged",
            "X-Timestamp": "1",
            "X-Internal-Token": "x",
            "Cookie": "session=1",
            "X-Forwarded-Host": "evil",
        },
    )
    assert r.status_code == 202 and r.json() == {"id": "o"}
    assert r.headers["x-upstream"] == "yes"
    sent = route.calls.last.request
    assert sent.url.query == b"trace=1"
    assert sent.headers["authorization"] == auth["Authorization"]
    assert sent.headers["idempotency-key"] == "idem-1"
    assert sent.headers["content-type"] == "application/json"
    for h in ("x-signature", "x-timestamp", "x-internal-token", "cookie", "x-forwarded-host"):
        assert h not in sent.headers, h


async def test_proxy_paths_map_to_upstreams(client, keys, mock):
    oid, pid = uuid.uuid4(), uuid.uuid4()
    o = mock.get(UPSTREAMS["orders"] + f"/orders/{oid}").respond(404, json={"detail": "nf"})
    p = mock.get(UPSTREAMS["catalog"] + "/products", params={"ids": str(pid)}).respond(
        200, json=[{"id": str(pid)}]
    )
    auth = keys.auth()
    assert (await client.get(f"/orders/{oid}", headers=auth)).status_code == 404
    r = await client.get(f"/products?ids={pid}", headers=auth)
    assert r.status_code == 200 and r.json() == [{"id": str(pid)}]
    assert o.call_count == p.call_count == 1


async def test_breaker_open_returns_503_without_calling_upstream(client, keys, mock, clock):
    route = mock.get(UPSTREAMS["catalog"] + "/products").respond(500, json={"detail": "boom"})
    auth = keys.auth()
    for _ in range(5):
        assert (await client.get("/products?ids=x", headers=auth)).status_code == 500
    r = await client.get("/products?ids=x", headers=auth)
    assert r.status_code == 503
    assert r.json() == {"error": "upstream_unavailable", "upstream": "catalog"}
    assert r.headers["Retry-After"] == "30"
    assert route.call_count == 5
    # Other upstreams are unaffected (one breaker per upstream).
    mock.get(UPSTREAMS["orders"] + "/orders").respond(200, json=[])
    assert (await client.get("/orders", headers=auth)).status_code == 200
    # After the reset timeout one probe goes through and closes the breaker.
    clock.now += 30
    route.respond(200, json=[])
    assert (await client.get("/products?ids=x", headers=auth)).status_code == 200
    assert route.call_count == 6


async def test_connection_errors_count_and_map_to_502(client, keys, mock):
    route = mock.get(UPSTREAMS["orders"] + "/orders").mock(
        side_effect=httpx.ConnectError("refused")
    )
    auth = keys.auth()
    for _ in range(5):
        r = await client.get("/orders", headers=auth)
        assert r.status_code == 502
        assert r.json() == {"error": "upstream_error", "upstream": "orders"}
    assert (await client.get("/orders", headers=auth)).status_code == 503
    assert route.call_count == 5


async def test_breaker_4xx_does_not_open(client, keys, mock):
    route = mock.get(UPSTREAMS["orders"] + "/orders").respond(404, json={})
    auth = keys.auth()
    for _ in range(12):
        assert (await client.get("/orders", headers=auth)).status_code == 404
    assert route.call_count == 12
    details = (await client.get("/health/details")).json()
    assert details["upstreams"]["orders"]["state"] == "closed"


async def test_health_details_shows_breaker_state(client, keys, mock, clock):
    mock.get(UPSTREAMS["payments"] + "/payments").respond(200)
    mock.get(UPSTREAMS["catalog"] + "/products").respond(503)
    auth = keys.auth()
    for _ in range(5):
        await client.get("/products?ids=x", headers=auth)
    r = await client.get("/health/details")
    assert r.status_code == 200
    body = r.json()
    assert body["redis"] == "ok"
    assert set(body["upstreams"]) == {"identity", "orders", "catalog", "payments"}
    assert body["upstreams"]["catalog"] == {"state": "open", "failures": 5, "opened_at": clock.now}
    assert body["upstreams"]["orders"] == {"state": "closed", "failures": 0, "opened_at": None}
    clock.now += 30
    body = (await client.get("/health/details")).json()
    assert body["upstreams"]["catalog"]["state"] == "half_open"


async def test_health_endpoints_public(client):
    assert (await client.get("/health/live")).json() == {"status": "ok"}
    assert (await client.get("/health/ready")).status_code == 200


async def test_unknown_paths_404_and_internal_paths_not_exposed(client, keys, mock):
    upstream = mock.route(host__in=("orders.test", "catalog.test", "payments.test")).respond(200)
    auth = keys.auth()
    for path in ("/internal/payments/callback", "/admin/sagas", "/payments", "/oauth/token"):
        assert (await client.get(path, headers=auth)).status_code == 404
    assert upstream.call_count == 0


async def test_peer_is_direct_client(app, mock):
    route = mock.post(UPSTREAMS["identity"] + "/auth/refresh").respond(200, json={})
    async with client_for(app, peer="192.0.2.77") as c:
        await c.post("/auth/refresh", json={}, headers={"X-Forwarded-For": "10.0.0.1"})
    assert route.calls.last.request.headers["x-forwarded-for"] == "10.0.0.1, 192.0.2.77"


MiB = 1024 * 1024


@pytest.mark.parametrize("path", ["/auth/login", "/orders"])
async def test_oversized_content_length_413_without_upstream_call(client, keys, mock, path):
    upstream = mock.route(host__in=("identity.test", "orders.test")).respond(200, json={})
    headers = {**keys.auth(), "Idempotency-Key": "k", "Content-Type": "application/json"}
    r = await client.post(path, content=b"x" * (MiB + 1), headers=headers)
    assert r.status_code == 413
    assert r.json() == {"error": "payload_too_large"}
    assert upstream.call_count == 0


@pytest.mark.parametrize("path", ["/auth/login", "/orders"])
async def test_chunked_body_crossing_cap_413_without_upstream_call(client, keys, mock, path):
    upstream = mock.route(host__in=("identity.test", "orders.test")).respond(200, json={})
    sent = 0

    async def chunks():
        nonlocal sent
        for _ in range(64):  # 64 x 64 KiB = 4 MiB, no Content-Length
            sent += 1
            yield b"y" * (64 * 1024)

    headers = {**keys.auth(), "Idempotency-Key": "k", "Content-Type": "application/json"}
    r = await client.post(path, content=chunks(), headers=headers)
    assert r.status_code == 413
    assert r.json() == {"error": "payload_too_large"}
    assert upstream.call_count == 0


async def test_body_at_cap_is_forwarded(client, mock):
    route = mock.post(UPSTREAMS["identity"] + "/auth/register").respond(201, json={})
    r = await client.post("/auth/register", content=b"z" * MiB)
    assert r.status_code == 201
    assert len(route.calls.last.request.content) == MiB
