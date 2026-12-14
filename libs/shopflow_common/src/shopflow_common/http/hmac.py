"""HMAC-SHA256 request signing with a timestamp (replay window)."""

import hashlib
import hmac
import time

SIGNATURE_HEADER = "X-Signature"
TIMESTAMP_HEADER = "X-Timestamp"


def sign(body: bytes, ts: int, key: bytes) -> str:
    return hmac.new(key, f"{ts}.".encode() + body, hashlib.sha256).hexdigest()


def verify(
    body: bytes,
    ts: int,
    sig: str,
    key: bytes,
    *,
    max_skew: int = 300,
    now: int | None = None,
) -> bool:
    current = int(time.time()) if now is None else now
    if abs(current - ts) > max_skew:
        return False
    return hmac.compare_digest(sign(body, ts, key), sig)
