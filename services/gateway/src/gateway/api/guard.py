"""Authentication + rate-limit dependencies.

The gateway is the edge: the client IP is the direct peer. An incoming X-Forwarded-For is
never trusted for the gateway's own decisions (it is only passed on, with the peer appended).
"""

from typing import Annotated

import structlog
from fastapi import Depends, Request
from redis.exceptions import RedisError
from shopflow_common.auth import Claims, require_user

from gateway.api.errors import RateLimited
from gateway.domain.ratelimit import hit
from gateway.metrics import RATELIMIT_ERRORS, RATELIMIT_REJECTED
from gateway.settings import Settings

log = structlog.get_logger("gateway.ratelimit")

_require_user = require_user()


def peer_ip(request: Request) -> str:
    return request.client.host if request.client else "unknown"


async def enforce(request: Request, buckets: list[tuple[str, str, int]]) -> None:
    """Check (label, key, limit) buckets in order; 429 on the first full one.

    Redis trouble fails OPEN (availability over strictness): ERROR log + counter.
    """
    st = request.app.state
    settings: Settings = st.settings
    for label, key, limit in buckets:
        try:
            decision = await hit(st.redis, key, limit, settings.rate_window_seconds)
        except (RedisError, OSError):
            log.error("ratelimit_redis_unavailable", key=key, exc_info=True)
            RATELIMIT_ERRORS.inc()
            return
        if not decision.allowed:
            RATELIMIT_REJECTED.labels(label).inc()
            log.info("rate_limited", key=key, retry_after=decision.retry_after)
            raise RateLimited(label, decision.retry_after)


async def anonymous(request: Request) -> None:
    limit = request.app.state.settings.rate_limit_all
    await enforce(request, [("ip", f"rl:ip:{peer_ip(request)}:all", limit)])


async def user(request: Request) -> Claims:
    claims = await _require_user(request)
    s: Settings = request.app.state.settings
    limit_all, _ = s.user_limits(claims.sub)
    await enforce(request, [("all", f"rl:{claims.sub}:all", limit_all)])
    return claims


async def order_writer(request: Request) -> Claims:
    claims = await _require_user(request)
    s: Settings = request.app.state.settings
    limit_all, limit_post = s.user_limits(claims.sub)
    await enforce(
        request,
        [
            ("all", f"rl:{claims.sub}:all", limit_all),
            ("post_orders", f"rl:{claims.sub}:post_orders", limit_post),
        ],
    )
    return claims


User = Annotated[Claims, Depends(user)]
OrderWriter = Annotated[Claims, Depends(order_writer)]
Anonymous = Annotated[None, Depends(anonymous)]
