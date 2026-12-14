"""GET /me/orders/{id}: order + payment + products, degrading to a partial answer.

The order is fetched first with the caller's own token, so orders enforces ownership (another
user's order is a 404). Payment and products are then fetched concurrently with the gateway's
service token, each under its own timeout. If either fails (error, timeout, 5xx, open circuit)
the answer is still 200 with ``partial: true`` and the upstream listed in ``unavailable``.
Without the order there is nothing to aggregate: orders failing is a 503.
"""

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any
from uuid import UUID

import httpx
import structlog
from fastapi import APIRouter, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from redis.asyncio import Redis
from redis.exceptions import RedisError

from gateway.api.errors import upstream_unavailable
from gateway.api.guard import User
from gateway.domain.breaker import CircuitOpen
from gateway.settings import Settings
from gateway.upstreams import Upstream

log = structlog.get_logger("gateway.aggregate")

router = APIRouter()

OUTER_SLACK_S = 1.0  # Redis ops are themselves capped by redis_timeout_seconds (0.5 s)


class Unavailable(Exception):
    """An upstream answered, but not with something usable (5xx, unexpected status)."""


class TokenUnavailable(Exception):
    """The gateway's service token could not be obtained (identity down or slow)."""


async def service_auth(up: Upstream, seconds: float) -> dict[str, str]:
    """Get the bearer for ``up`` BEFORE its breaker is involved, under its own deadline.

    Identity trouble must not count against payments/catalog: a failure here makes the
    upstream unavailable for this request (partial) but gives its breaker no verdict.
    """
    try:
        async with asyncio.timeout(seconds):
            token = await up.token_client().token()
    except (httpx.HTTPError, TimeoutError, KeyError, ValueError) as exc:
        raise TokenUnavailable(f"service token for {up.name}: {exc!r}") from exc
    return {"authorization": f"Bearer {token}"}


def _check_auth(up: Upstream, resp: httpx.Response) -> None:
    if resp.status_code == 401:  # token revoked/rotated: refetch next time
        up.token_client().invalidate()
        raise Unavailable(f"{up.name} rejected the service token")


def product_cache_key(product_id: str) -> str:
    return f"cache:product:{product_id}"


async def _bounded[T](coro: Awaitable[T], seconds: float) -> T:
    async with asyncio.timeout(seconds):
        return await coro


async def _guarded(
    up: Upstream, request: Callable[[], Awaitable[httpx.Response]], seconds: float
) -> httpx.Response:
    """One upstream call under its breaker with a hard deadline INSIDE the breaker.

    httpx timeouts are per phase (connect, read, ...), not total, so a deadline is still
    needed; placing it inside ``breaker.call`` makes an expired deadline a TimeoutError the
    breaker counts as a failure. An outer deadline would surface as a cancellation, which
    the breaker treats as "no verdict" - a hanging upstream would never open the circuit.
    """
    return await up.breaker.call(lambda: _bounded(request(), seconds))


async def fetch_payment(
    up: Upstream, order_id: UUID, per_call_s: float, token_s: float
) -> dict[str, Any] | None:
    auth = await service_auth(up, token_s)
    resp = await _guarded(
        up,
        lambda: up.client.get(
            "/payments", params={"order_id": str(order_id)}, headers=auth, timeout=per_call_s
        ),
        per_call_s,
    )
    _check_auth(up, resp)
    if resp.status_code == 404:
        return None  # no payment yet (e.g. the saga failed before authorization)
    if resp.status_code != 200:
        raise Unavailable(f"payments answered {resp.status_code}")
    body: dict[str, Any] = resp.json()
    return body


async def fetch_products(
    up: Upstream, redis: Redis, ids: list[str], per_call_s: float, ttl: int, token_s: float
) -> list[dict[str, Any]]:
    """Cache-then-catalog. Only name and price are cached: stock is NEVER cached."""
    found: dict[str, dict[str, Any]] = {}
    if not ids:
        return []
    try:
        cached = await redis.mget([product_cache_key(i) for i in ids])
    except (RedisError, OSError):
        log.warning("product_cache_unavailable", exc_info=True)
        cached = [None] * len(ids)
    for pid, raw in zip(ids, cached, strict=True):
        if raw is not None:
            found[pid] = json.loads(raw)

    missing = [pid for pid in ids if pid not in found]
    if missing:
        auth = await service_auth(up, token_s)
        resp = await _guarded(
            up,
            lambda: up.client.get(
                "/products", params={"ids": ",".join(missing)}, headers=auth, timeout=per_call_s
            ),
            per_call_s,
        )
        _check_auth(up, resp)
        if resp.status_code != 200:
            raise Unavailable(f"catalog answered {resp.status_code}")
        fresh = {
            str(p["id"]): {"name": p["name"], "price_cents": p["price_cents"]} for p in resp.json()
        }
        found.update(fresh)
        if fresh:
            try:
                pipe = redis.pipeline(transaction=False)
                for pid, entry in fresh.items():
                    pipe.set(product_cache_key(pid), json.dumps(entry), ex=ttl)
                await pipe.execute()
            except (RedisError, OSError):
                log.warning("product_cache_write_failed", exc_info=True)
    return [{"id": pid, **found[pid]} for pid in ids if pid in found]


@router.get("/me/orders/{order_id}")
async def my_order(order_id: UUID, request: Request, claims: User) -> Response:
    st = request.app.state
    settings: Settings = st.settings
    timeout = settings.aggregate_timeout_seconds
    orders: Upstream = st.upstreams["orders"]

    auth = {"authorization": request.headers["authorization"]}
    try:
        resp = await _guarded(
            orders,
            lambda: orders.client.get(f"/orders/{order_id}", headers=auth, timeout=timeout),
            timeout,
        )
    except CircuitOpen as exc:
        return upstream_unavailable("orders", exc.retry_after)
    except (httpx.TransportError, TimeoutError):
        log.warning("aggregate_orders_unavailable", order_id=str(order_id), exc_info=True)
        return upstream_unavailable("orders")
    if resp.status_code >= 500:
        return upstream_unavailable("orders")
    if resp.status_code != 200:
        # 404 (missing or not the caller's), 401, 403: the caller sees orders' answer.
        return JSONResponse({"detail": _detail(resp)}, status_code=resp.status_code)

    order: dict[str, Any] = resp.json()["order"]
    if order.get("user_id") != claims.sub:  # defence in depth; orders already checks
        raise HTTPException(404, "order_not_found")

    # Each upstream call carries its own deadline (inside its breaker); the outer bound only
    # caps the cache round-trips around it, so it gets a little slack.
    token_s = settings.token_timeout_seconds
    outer = token_s + timeout + OUTER_SLACK_S
    product_ids = list(dict.fromkeys(str(line["product_id"]) for line in order.get("lines", [])))
    payment_result, products_result = await asyncio.gather(
        _bounded(fetch_payment(st.upstreams["payments"], order_id, timeout, token_s), outer),
        _bounded(
            fetch_products(
                st.upstreams["catalog"],
                st.redis,
                product_ids,
                timeout,
                settings.product_cache_ttl_seconds,
                token_s,
            ),
            outer,
        ),
        return_exceptions=True,
    )

    unavailable: list[str] = []
    payment: dict[str, Any] | None = None
    products: list[dict[str, Any]] = []
    if isinstance(payment_result, BaseException):
        _log_failure("payments", payment_result)
        unavailable.append("payments")
    else:
        payment = payment_result
    if isinstance(products_result, BaseException):
        _log_failure("catalog", products_result)
        unavailable.append("catalog")
    else:
        products = products_result

    return JSONResponse(
        {
            "order": order,
            "payment": payment,
            "products": products,
            "partial": bool(unavailable),
            "unavailable": unavailable,
        }
    )


def _detail(resp: httpx.Response) -> Any:
    try:
        return resp.json().get("detail", "upstream_error")
    except (ValueError, AttributeError):
        return "upstream_error"


def _log_failure(upstream: str, exc: BaseException) -> None:
    if isinstance(exc, asyncio.CancelledError):
        raise exc
    expected = (CircuitOpen, Unavailable, TokenUnavailable, httpx.HTTPError, TimeoutError)
    log.warning(
        "aggregate_upstream_unavailable",
        upstream=upstream,
        error=repr(exc),
        exc_info=None if isinstance(exc, expected) else exc,
    )
