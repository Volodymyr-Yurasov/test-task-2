"""HMAC-SHA256 request signing with a timestamp (replay window)."""

import hashlib
import hmac
import time
from collections.abc import Mapping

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
    try:
        sig_bytes = sig.encode("ascii")  # compare_digest(str, str) raises on non-ASCII
    except UnicodeEncodeError:
        return False
    return hmac.compare_digest(sign(body, ts, key).encode("ascii"), sig_bytes)


_MAX_TS = 10**11  # year ~5138; anything larger is garbage


def _header(headers: Mapping[str, str], name: str) -> str | None:
    value = headers.get(name)
    return value if value is not None else headers.get(name.lower())


def verify_headers(
    body: bytes,
    headers: Mapping[str, str],
    key: bytes,
    *,
    max_skew: int = 300,
    now: int | None = None,
) -> bool:
    """Verify X-Signature / X-Timestamp headers; returns False on any problem."""
    sig = _header(headers, SIGNATURE_HEADER)
    raw_ts = _header(headers, TIMESTAMP_HEADER)
    if sig is None or raw_ts is None:
        return False
    if not (raw_ts.isascii() and raw_ts.isdigit()) or len(raw_ts) > 12:
        return False
    try:
        ts = int(raw_ts)
    except ValueError:
        return False
    if ts >= _MAX_TS:
        return False
    return verify(body, ts, sig, key, max_skew=max_skew, now=now)
