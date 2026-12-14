"""Transparent proxy routes to identity (/auth/*), orders and catalog."""

import re
from uuid import UUID

import httpx
import structlog
from fastapi import APIRouter, HTTPException, Request, Response
from fastapi.responses import JSONResponse

from gateway.api.guard import Anonymous, OrderWriter, User, peer_ip
from gateway.upstreams import Upstream

log = structlog.get_logger("gateway.proxy")

router = APIRouter()

# Allowlist: only these client headers reach an upstream. Anything else (X-Signature,
# X-Timestamp, internal headers, cookies, forwarded-host spoofing) is dropped. traceparent
# is NOT copied: the OTel httpx instrumentation injects the gateway span's context.
FORWARD_REQUEST_HEADERS = frozenset(
    {"authorization", "idempotency-key", "content-type", "accept", "accept-language"}
)
# Hop-by-hop headers (RFC 9110 7.6.1) plus framing headers Starlette recomputes.
DROP_RESPONSE_HEADERS = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "trailers",
        "transfer-encoding",
        "upgrade",
        "content-length",
        "content-encoding",  # httpx already decoded the body
    }
)


def forwarded_headers(request: Request) -> dict[str, str]:
    headers = {k: v for k, v in request.headers.items() if k in FORWARD_REQUEST_HEADERS}
    # Append the direct peer (T7 contract: identity trusts the rightmost entry).
    prior = request.headers.get("x-forwarded-for")
    peer = peer_ip(request)
    headers["x-forwarded-for"] = f"{prior}, {peer}" if prior else peer
    return headers


def to_response(resp: httpx.Response) -> Response:
    out = Response(content=resp.content, status_code=resp.status_code)
    for key, value in resp.headers.multi_items():
        if key.lower() not in DROP_RESPONSE_HEADERS:
            out.headers.append(key, value)
    return out


class PayloadTooLarge(Exception):
    pass


def payload_too_large() -> JSONResponse:
    return JSONResponse({"error": "payload_too_large"}, status_code=413)


async def read_body(request: Request, cap: int) -> bytes:
    """Read the request body, never buffering more than ``cap`` bytes.

    A declared Content-Length over the cap is rejected before reading anything; otherwise
    (chunked, or a lying Content-Length) the stream is counted and cut off on crossing.
    """
    declared = request.headers.get("content-length")
    if declared is not None:
        try:
            if int(declared) > cap:
                raise PayloadTooLarge
        except ValueError:
            pass  # malformed: fall through to the counted read
    chunks: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > cap:
            raise PayloadTooLarge
        chunks.append(chunk)
    return b"".join(chunks)


async def forward(request: Request, name: str, path: str) -> Response:
    upstream: Upstream = request.app.state.upstreams[name]
    try:
        body = await read_body(request, request.app.state.settings.max_body_bytes)
    except PayloadTooLarge:
        log.info("payload_too_large", upstream=name, path=path)
        return payload_too_large()
    url = path + (f"?{request.url.query}" if request.url.query else "")
    outgoing = upstream.client.build_request(
        request.method, url, headers=forwarded_headers(request), content=body
    )
    try:
        resp = await upstream.breaker.call(lambda: upstream.client.send(outgoing))
    except httpx.TimeoutException:
        log.warning("upstream_timeout", upstream=name, path=path)
        return JSONResponse({"error": "upstream_timeout", "upstream": name}, status_code=504)
    except httpx.TransportError as exc:
        log.warning("upstream_error", upstream=name, path=path, error=repr(exc))
        return JSONResponse({"error": "upstream_error", "upstream": name}, status_code=502)
    return to_response(resp)


AUTH_METHODS = ["GET", "POST", "PUT", "PATCH", "DELETE"]
# Plain segments only: no "." / ".." that an upstream URL normaliser could resolve to a
# path outside /auth (e.g. /auth/../oauth/token).
_AUTH_PATH = re.compile(r"[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*")


@router.api_route("/auth/{path:path}", methods=AUTH_METHODS, include_in_schema=False)
async def auth_proxy(path: str, request: Request, _: Anonymous) -> Response:
    if not _AUTH_PATH.fullmatch(path):
        raise HTTPException(404, "not_found")
    return await forward(request, "identity", f"/auth/{path}")


@router.post("/orders")
async def create_order(request: Request, _: OrderWriter) -> Response:
    return await forward(request, "orders", "/orders")


@router.get("/orders")
async def list_orders(request: Request, _: User) -> Response:
    return await forward(request, "orders", "/orders")


@router.get("/orders/{order_id}")
async def get_order(order_id: UUID, request: Request, _: User) -> Response:
    return await forward(request, "orders", f"/orders/{order_id}")


@router.get("/products")
async def list_products(request: Request, _: User) -> Response:
    return await forward(request, "catalog", "/products")


@router.get("/products/{product_id}")
async def get_product(product_id: UUID, request: Request, _: User) -> Response:
    return await forward(request, "catalog", f"/products/{product_id}")
