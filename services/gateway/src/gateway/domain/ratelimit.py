"""Sliding-window-log rate limiter: one atomic Lua script per hit, Redis is the only state.

Each admitted request is a member of a sorted set scored by its timestamp (ms). Members are
unique per request (time + random suffix) so hits within the same millisecond are all counted.
Rejected requests are not logged, so a client hammering a full window does not extend it.
The clock is Redis ``TIME`` by default, so replicas with skewed clocks still share one window.
"""

import math
import uuid
from dataclasses import dataclass

from redis.asyncio import Redis

# KEYS[1] key; ARGV: limit, window_ms, member suffix, now_ms (optional; "" -> Redis TIME)
_SCRIPT = """
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local now = tonumber(ARGV[4])
if not now then
  local t = redis.call('TIME')
  now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
local count = redis.call('ZCARD', KEYS[1])
if count < limit then
  redis.call('ZADD', KEYS[1], now, now .. ':' .. ARGV[3])
  redis.call('PEXPIRE', KEYS[1], window)
  return {1, limit - count - 1, 0}
end
local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
local retry = window
if oldest[2] then
  retry = tonumber(oldest[2]) + window - now
end
return {0, 0, retry}
"""


@dataclass(frozen=True)
class Decision:
    allowed: bool
    remaining: int
    retry_after: int  # whole seconds (>= 1) when rejected, 0 when allowed


async def hit(
    redis: Redis, key: str, limit: int, window_s: int, *, now_ms: int | None = None
) -> Decision:
    raw = await redis.eval(
        _SCRIPT,
        1,
        key,
        limit,
        window_s * 1000,
        uuid.uuid4().hex,
        "" if now_ms is None else now_ms,
    )
    allowed, remaining, retry_ms = (int(x) for x in raw)
    if allowed:
        return Decision(True, remaining, 0)
    return Decision(False, 0, max(1, math.ceil(retry_ms / 1000)))
