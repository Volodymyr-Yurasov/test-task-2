"""Helpers for tests across services: key generation, JWKS documents, token minting.

Nothing in production modules imports this module.
"""

import base64
import time
import uuid
from collections.abc import Iterable
from typing import Any

import httpx
import jwt
from cryptography.hazmat.primitives.asymmetric import rsa

ISSUER = "shopflow-identity"
AUDIENCE = "shopflow"


def generate_rsa_keypair() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


def _b64(n: int) -> str:
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big")
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def jwks_for(*public_keys_with_kids: tuple[rsa.RSAPublicKey, str]) -> dict[str, Any]:
    keys = []
    for public_key, kid in public_keys_with_kids:
        numbers = public_key.public_numbers()
        keys.append(
            {
                "kty": "RSA",
                "use": "sig",
                "alg": "RS256",
                "kid": kid,
                "n": _b64(numbers.n),
                "e": _b64(numbers.e),
            }
        )
    return {"keys": keys}


def mint_token(
    private_key: rsa.RSAPrivateKey,
    kid: str,
    *,
    sub: str,
    scopes: Iterable[str] = (),
    token_type: str = "user",
    ttl: int = 900,
    **overrides: Any,
) -> str:
    """Mint an RS256 token. Pass ``name=None`` in overrides to drop a claim."""
    now = int(time.time())
    claims: dict[str, Any] = {
        "iss": ISSUER,
        "aud": AUDIENCE,
        "sub": sub,
        "scope": " ".join(scopes),
        "token_type": token_type,
        "jti": str(uuid.uuid4()),
        "iat": now,
        "exp": now + ttl,
    }
    claims.update(overrides)
    claims = {k: v for k, v in claims.items() if v is not None}
    return jwt.encode(claims, private_key, algorithm="RS256", headers={"kid": kid})


class FakeJwksServer:
    """Serves a mutable JWKS through an httpx MockTransport and counts fetches."""

    def __init__(self, *public_keys_with_kids: tuple[rsa.RSAPublicKey, str]) -> None:
        self.document = jwks_for(*public_keys_with_kids)
        self.fetch_count = 0
        self.fail = False
        self.delay: float = 0.0
        self.transport = httpx.MockTransport(self._handle)

    def set_keys(self, *public_keys_with_kids: tuple[rsa.RSAPublicKey, str]) -> None:
        self.document = jwks_for(*public_keys_with_kids)

    async def _handle(self, request: httpx.Request) -> httpx.Response:
        import asyncio

        self.fetch_count += 1
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.fail:
            raise httpx.ConnectError("jwks unreachable", request=request)
        return httpx.Response(200, json=self.document)

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=self.transport)
