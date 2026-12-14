"""RS256 JWT verification against a cached, rotating JWKS."""

import asyncio
import json
import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, cast

import httpx
import jwt
import structlog
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey
from jwt.algorithms import RSAAlgorithm

from shopflow_common.auth.claims import Claims, InvalidToken

log = structlog.get_logger(__name__)

_REQUIRED = ["exp", "iat", "iss", "aud", "sub", "token_type"]


class JwksVerifier:
    def __init__(
        self,
        jwks_url: str,
        *,
        audience: str = "shopflow",
        issuer: str = "shopflow-identity",
        cache_ttl: float = 300,
        min_refetch_interval: float = 30,
        leeway: float = 30,
        max_stale: float = 24 * 3600,
        clock: Callable[[], float] = time.monotonic,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._url = jwks_url
        self._audience = audience
        self._issuer = issuer
        self._cache_ttl = cache_ttl
        self._min_refetch = min_refetch_interval
        self._leeway = leeway
        self._max_stale = max_stale
        self._now = clock
        self._http = http_client or httpx.AsyncClient(timeout=5.0)
        self._keys: dict[str, RSAPublicKey] = {}
        self._loaded_at: float | None = None  # monotonic time of last successful fetch
        self._last_attempt: float | None = None  # monotonic time of last fetch attempt
        self._generation = 0  # bumped on every successful fetch
        self._lock = asyncio.Lock()

    async def verify(self, token: str) -> Claims:
        try:
            header = jwt.get_unverified_header(token)
        except jwt.PyJWTError as exc:
            raise InvalidToken(f"malformed token: {exc}") from exc
        # Algorithm is checked BEFORE any key lookup; only RS256 is ever accepted.
        if header.get("alg") != "RS256":
            raise InvalidToken(f"disallowed alg {header.get('alg')!r}")
        kid = header.get("kid")
        if not isinstance(kid, str) or not kid:
            raise InvalidToken("missing kid")

        key = await self._key_for(kid)
        try:
            payload = jwt.decode(
                token,
                key,
                algorithms=["RS256"],
                audience=self._audience,
                issuer=self._issuer,
                leeway=self._leeway,
                options={"require": _REQUIRED},
            )
        except jwt.PyJWTError as exc:
            raise InvalidToken(f"{type(exc).__name__}: {exc}") from exc
        return self._to_claims(payload)

    @staticmethod
    def _to_claims(payload: dict[str, Any]) -> Claims:
        token_type = payload["token_type"]
        if token_type not in ("user", "service"):
            raise InvalidToken(f"bad token_type {token_type!r}")
        scope = payload.get("scope", "")
        if not isinstance(scope, str):
            raise InvalidToken("scope must be a space-separated string")
        sub = payload["sub"]
        if not isinstance(sub, str) or not sub:
            raise InvalidToken("bad sub")
        return Claims(
            sub=sub,
            scopes=frozenset(scope.split()),
            token_type=token_type,
            jti=str(payload.get("jti", "")),
            exp=datetime.fromtimestamp(payload["exp"], tz=UTC),
        )

    def _fresh(self) -> bool:
        return self._loaded_at is not None and self._now() - self._loaded_at < self._cache_ttl

    def _within_stale(self) -> bool:
        return self._loaded_at is not None and self._now() - self._loaded_at < self._max_stale

    async def _key_for(self, kid: str) -> RSAPublicKey:
        if self._fresh() and kid in self._keys:
            return self._keys[kid]
        generation = self._generation
        async with self._lock:
            if self._generation != generation:
                # Someone else fetched while we waited: share their result.
                pass
            elif not self._fresh() or kid not in self._keys:
                await self._refetch_locked()
        # Stale-if-error: a KNOWN kid keeps verifying for up to max_stale after the last
        # successful fetch; an unknown kid is never validated by stale keys.
        if kid in self._keys and (self._fresh() or self._within_stale()):
            return self._keys[kid]
        raise InvalidToken(f"no usable key for kid {kid!r}")

    async def _refetch_locked(self) -> None:
        now = self._now()
        if self._last_attempt is not None and now - self._last_attempt < self._min_refetch:
            return
        self._last_attempt = now
        try:
            resp = await self._http.get(self._url)
            resp.raise_for_status()
            document = resp.json()
            keys = self._parse(document)
        except (httpx.HTTPError, ValueError) as exc:
            log.warning("jwks_fetch_failed", url=self._url, error=str(exc))
            return
        self._keys = keys
        self._loaded_at = self._now()
        self._generation += 1

    @staticmethod
    def _parse(document: Any) -> dict[str, RSAPublicKey]:
        keys: dict[str, RSAPublicKey] = {}
        for jwk in document["keys"]:
            kid = jwk.get("kid")
            if jwk.get("kty") != "RSA" or not isinstance(kid, str):
                continue
            try:
                keys[kid] = cast(RSAPublicKey, RSAAlgorithm.from_jwk(json.dumps(jwk)))
            except (jwt.PyJWTError, ValueError):
                log.warning("jwks_bad_key", kid=kid)
        return keys
