import asyncio
import json
import uuid

import httpx
import pytest
from gateway_support import UPSTREAMS

pytestmark = pytest.mark.integration

P1, P2 = uuid.uuid4(), uuid.uuid4()


def order_doc(user: str, oid: uuid.UUID, payment_id: str | None = "pay-1") -> dict:
    return {
        "order": {
            "id": str(oid),
            "user_id": user,
            "status": "CONFIRMED",
            "total_cents": 1300,
            "lines": [
                {"product_id": str(P1), "qty": 1, "unit_price_cents": 1000},
                {"product_id": str(P2), "qty": 3, "unit_price_cents": 100},
            ],
        },
        "saga": {"status": "COMPLETED", "payment_id": payment_id},
    }


PAYMENT = {"id": "pay-1", "status": "captured", "amount_cents": 1300}
CATALOG = [
    {"id": str(P1), "sku": "A", "name": "Keyboard", "price_cents": 1000, "available": 7},
    {"id": str(P2), "sku": "B", "name": "Cable", "price_cents": 100, "stock": 99},
]


def setup_order(mock, user: str, oid: uuid.UUID, **kw):
    return mock.get(UPSTREAMS["orders"] + f"/orders/{oid}").respond(
        200, json=order_doc(user, oid, **kw)
    )


def setup_payment(mock, oid: uuid.UUID):
    return mock.get(UPSTREAMS["payments"] + "/payments", params={"order_id": str(oid)}).respond(
        200, json=PAYMENT
    )


def setup_catalog(mock):
    return mock.get(UPSTREAMS["catalog"] + "/products").respond(200, json=CATALOG)


async def test_aggregate_full(client, keys, mock):
    user, oid = str(uuid.uuid4()), uuid.uuid4()
    orders = setup_order(mock, user, oid)
    payments = setup_payment(mock, oid)
    catalog = setup_catalog(mock)
    auth = keys.auth(user)
    r = await client.get(f"/me/orders/{oid}", headers=auth)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["order"]["id"] == str(oid)
    assert body["payment"] == PAYMENT
    assert body["products"] == [
        {"id": str(P1), "name": "Keyboard", "price_cents": 1000},
        {"id": str(P2), "name": "Cable", "price_cents": 100},
    ]
    assert body["partial"] is False and body["unavailable"] == []
    # The order is fetched with the USER's token (orders enforces ownership) ...
    assert orders.calls.last.request.headers["authorization"] == auth["Authorization"]
    # ... payments and catalog with the gateway's service token.
    assert payments.calls.last.request.headers["authorization"] == "Bearer svc-token"
    assert catalog.calls.last.request.headers["authorization"] == "Bearer svc-token"
    ids = catalog.calls.last.request.url.params["ids"].split(",")
    assert sorted(ids) == sorted([str(P1), str(P2)])


async def test_aggregate_partial_when_payments_down(client, keys, mock):
    user, oid = str(uuid.uuid4()), uuid.uuid4()
    setup_order(mock, user, oid)
    setup_catalog(mock)
    pay = mock.get(UPSTREAMS["payments"] + "/payments").mock(
        side_effect=httpx.ConnectError("refused")
    )
    auth = keys.auth(user)
    for _ in range(6):  # 5 failures open the payments breaker; the 6th fails fast
        r = await client.get(f"/me/orders/{oid}", headers=auth)
        assert r.status_code == 200
        body = r.json()
        assert body["partial"] is True and body["unavailable"] == ["payments"]
        assert body["payment"] is None
        assert body["order"]["id"] == str(oid) and len(body["products"]) == 2
    assert pay.call_count == 5
    details = (await client.get("/health/details")).json()
    assert details["upstreams"]["payments"]["state"] == "open"


async def test_aggregate_partial_on_payment_timeout_and_5xx(client, keys, mock):
    user, oid = str(uuid.uuid4()), uuid.uuid4()
    setup_order(mock, user, oid)
    setup_catalog(mock)
    pay = mock.get(UPSTREAMS["payments"] + "/payments")
    pay.mock(side_effect=httpx.ReadTimeout("slow"))
    auth = keys.auth(user)
    body = (await client.get(f"/me/orders/{oid}", headers=auth)).json()
    assert body["partial"] is True and body["unavailable"] == ["payments"]
    pay.mock(side_effect=None)
    pay.respond(500)
    body = (await client.get(f"/me/orders/{oid}", headers=auth)).json()
    assert body["partial"] is True and body["unavailable"] == ["payments"]


async def test_aggregate_no_payment_yet_is_not_partial(client, keys, mock):
    user, oid = str(uuid.uuid4()), uuid.uuid4()
    setup_order(mock, user, oid, payment_id=None)
    setup_catalog(mock)
    mock.get(UPSTREAMS["payments"] + "/payments").respond(404, json={"detail": "nf"})
    body = (await client.get(f"/me/orders/{oid}", headers=keys.auth(user))).json()
    assert body["payment"] is None and body["partial"] is False


async def test_aggregate_partial_when_catalog_down(client, keys, mock):
    user, oid = str(uuid.uuid4()), uuid.uuid4()
    setup_order(mock, user, oid)
    setup_payment(mock, oid)
    mock.get(UPSTREAMS["catalog"] + "/products").mock(side_effect=httpx.ConnectError("x"))
    body = (await client.get(f"/me/orders/{oid}", headers=keys.auth(user))).json()
    assert body["partial"] is True and body["unavailable"] == ["catalog"]
    assert body["products"] == [] and body["payment"] == PAYMENT


async def test_aggregate_other_users_order_404(client, keys, mock):
    oid = uuid.uuid4()
    # orders enforces ownership with the forwarded user token and answers 404.
    mock.get(UPSTREAMS["orders"] + f"/orders/{oid}").respond(404, json={"detail": "nf"})
    pay = mock.get(UPSTREAMS["payments"] + "/payments").respond(200, json=PAYMENT)
    cat = setup_catalog(mock)
    r = await client.get(f"/me/orders/{oid}", headers=keys.auth())
    assert r.status_code == 404
    assert pay.call_count == cat.call_count == 0


async def test_aggregate_order_of_other_user_404_even_if_orders_returns_it(client, keys, mock):
    # Defence in depth: a 200 whose user_id is not the caller's is still a 404.
    oid = uuid.uuid4()
    setup_order(mock, str(uuid.uuid4()), oid)
    r = await client.get(f"/me/orders/{oid}", headers=keys.auth())
    assert r.status_code == 404


@pytest.mark.parametrize("failure", ["connect", "500", "timeout"])
async def test_aggregate_503_when_orders_down(client, keys, mock, failure):
    oid = uuid.uuid4()
    route = mock.get(UPSTREAMS["orders"] + f"/orders/{oid}")
    if failure == "connect":
        route.mock(side_effect=httpx.ConnectError("refused"))
    elif failure == "timeout":
        route.mock(side_effect=httpx.ReadTimeout("slow"))
    else:
        route.respond(500)
    r = await client.get(f"/me/orders/{oid}", headers=keys.auth())
    assert r.status_code == 503
    assert r.json() == {"error": "upstream_unavailable", "upstream": "orders"}


async def test_product_cache_hit_skips_catalog(client, keys, mock, redis):
    user, oid = str(uuid.uuid4()), uuid.uuid4()
    setup_order(mock, user, oid)
    setup_payment(mock, oid)
    cat = setup_catalog(mock)
    auth = keys.auth(user)
    first = (await client.get(f"/me/orders/{oid}", headers=auth)).json()
    assert cat.call_count == 1
    ttl = await redis.ttl(f"cache:product:{P1}")
    assert 0 < ttl <= 60
    second = (await client.get(f"/me/orders/{oid}", headers=auth)).json()
    assert cat.call_count == 1  # served entirely from the cache
    assert second["products"] == first["products"]
    # A partial miss fetches only the missing id.
    await redis.delete(f"cache:product:{P2}")
    await client.get(f"/me/orders/{oid}", headers=auth)
    assert cat.call_count == 2
    assert cat.calls.last.request.url.params["ids"] == str(P2)


async def test_product_cache_never_stores_stock(client, keys, mock, redis):
    user, oid = str(uuid.uuid4()), uuid.uuid4()
    setup_order(mock, user, oid)
    setup_payment(mock, oid)
    setup_catalog(mock)
    await client.get(f"/me/orders/{oid}", headers=keys.auth(user))
    for pid in (P1, P2):
        cached = json.loads(await redis.get(f"cache:product:{pid}"))
        assert set(cached) == {"name", "price_cents"}
    keys_in_redis = [k async for k in redis.scan_iter("cache:*")]
    assert sorted(keys_in_redis) == sorted([f"cache:product:{P1}", f"cache:product:{P2}"])


async def test_products_proxy_is_not_cached(client, keys, mock, redis):
    route = setup_catalog(mock)
    auth = keys.auth()
    await client.get(f"/products?ids={P1}", headers=auth)
    await client.get(f"/products?ids={P1}", headers=auth)
    assert route.call_count == 2
    assert [k async for k in redis.scan_iter("cache:*")] == []


async def test_aggregate_hanging_payments_counts_as_breaker_failure(client, keys, mock, settings):
    # A dead host that never answers (seen in compose with a stopped container): the 2 s
    # deadline must be recorded by the breaker as a failure, not swallowed as a cancellation.
    settings.aggregate_timeout_seconds = 0.2
    user, oid = str(uuid.uuid4()), uuid.uuid4()
    setup_order(mock, user, oid)
    setup_catalog(mock)

    hits = 0

    async def hang(request):
        nonlocal hits
        hits += 1
        await asyncio.sleep(5)
        return httpx.Response(200, json=PAYMENT)

    mock.get(UPSTREAMS["payments"] + "/payments").mock(side_effect=hang)
    auth = keys.auth(user)
    for _ in range(6):
        body = (await client.get(f"/me/orders/{oid}", headers=auth)).json()
        assert body["partial"] is True and body["unavailable"] == ["payments"]
    assert hits == 5  # the 6th request failed fast on the open circuit
    details = (await client.get("/health/details")).json()
    assert details["upstreams"]["payments"]["state"] == "open"


async def test_aggregate_hanging_orders_503_and_counts(client, keys, mock, settings):
    settings.aggregate_timeout_seconds = 0.2
    oid = uuid.uuid4()

    async def hang(request):
        await asyncio.sleep(5)
        return httpx.Response(200)

    mock.get(UPSTREAMS["orders"] + f"/orders/{oid}").mock(side_effect=hang)
    r = await client.get(f"/me/orders/{oid}", headers=keys.auth())
    assert r.status_code == 503
    details = (await client.get("/health/details")).json()
    assert details["upstreams"]["orders"]["failures"] == 1


async def test_token_endpoint_down_gives_partial_without_breaker_verdict(client, keys, mock):
    user, oid = str(uuid.uuid4()), uuid.uuid4()
    setup_order(mock, user, oid)
    pay = setup_payment(mock, oid)
    cat = setup_catalog(mock)
    mock["token"].mock(side_effect=httpx.ConnectError("identity down"))
    auth = keys.auth(user)
    for _ in range(6):
        r = await client.get(f"/me/orders/{oid}", headers=auth)
        assert r.status_code == 200
        body = r.json()
        assert body["partial"] is True
        assert body["unavailable"] == ["payments", "catalog"]
        assert body["order"]["id"] == str(oid)
    assert pay.call_count == cat.call_count == 0
    ups = (await client.get("/health/details")).json()["upstreams"]
    for name in ("payments", "catalog"):
        assert ups[name] == {"state": "closed", "failures": 0, "opened_at": None}
    # Identity recovers: the next request fetches a token and is complete again.
    mock["token"].mock(side_effect=None)
    mock["token"].respond(200, json={"access_token": "svc-token", "expires_in": 900})
    body = (await client.get(f"/me/orders/{oid}", headers=auth)).json()
    assert body["partial"] is False and body["payment"] == PAYMENT


async def test_token_endpoint_hanging_is_bounded_and_no_verdict(client, keys, mock, settings):
    settings.token_timeout_seconds = 0.2
    user, oid = str(uuid.uuid4()), uuid.uuid4()
    setup_order(mock, user, oid)
    setup_payment(mock, oid)
    setup_catalog(mock)

    async def hang(request):
        await asyncio.sleep(5)
        return httpx.Response(200, json={"access_token": "late", "expires_in": 900})

    mock["token"].mock(side_effect=hang)
    r = await client.get(f"/me/orders/{oid}", headers=keys.auth(user))
    body = r.json()
    assert body["partial"] is True and body["unavailable"] == ["payments", "catalog"]
    ups = (await client.get("/health/details")).json()["upstreams"]
    assert ups["payments"]["failures"] == ups["catalog"]["failures"] == 0


async def test_cached_products_need_no_service_token(client, keys, mock, redis):
    user, oid = str(uuid.uuid4()), uuid.uuid4()
    setup_order(mock, user, oid)
    setup_payment(mock, oid)
    setup_catalog(mock)
    auth = keys.auth(user)
    await client.get(f"/me/orders/{oid}", headers=auth)  # warms the cache
    tokens = mock["token"].call_count
    # The token is cached in-process, so the catalog is skipped and no fetch happens either.
    body = (await client.get(f"/me/orders/{oid}", headers=auth)).json()
    assert body["partial"] is False and len(body["products"]) == 2
    assert mock["token"].call_count == tokens


async def test_service_token_sent_as_bearer_once(client, keys, mock):
    user, oid = str(uuid.uuid4()), uuid.uuid4()
    setup_order(mock, user, oid)
    pay = setup_payment(mock, oid)
    setup_catalog(mock)
    await client.get(f"/me/orders/{oid}", headers=keys.auth(user))
    assert pay.calls.last.request.headers["authorization"] == "Bearer svc-token"
    assert mock["token"].call_count == 1  # one fetch shared by payments and catalog
