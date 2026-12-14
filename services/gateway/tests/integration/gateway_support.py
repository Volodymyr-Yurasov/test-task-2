"""Helpers shared by the gateway integration tests."""

import uuid
from dataclasses import dataclass

import httpx
from cryptography.hazmat.primitives.asymmetric import rsa
from gateway.settings import Settings
from shopflow_common.auth import JwksVerifier
from shopflow_common.auth.testing import FakeJwksServer, mint_token

KID = "gw-test-key"

UPSTREAMS = {
    "identity": "http://identity.test",
    "orders": "http://orders.test",
    "catalog": "http://catalog.test",
    "payments": "http://payments.test",
}


class Clock:
    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now


@dataclass
class Keys:
    private: rsa.RSAPrivateKey
    jwks: FakeJwksServer

    def token(self, sub: str | None = None, **kw: object) -> str:
        return mint_token(self.private, KID, sub=sub or str(uuid.uuid4()), scopes=["user"], **kw)

    def auth(self, sub: str | None = None, **kw: object) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token(sub, **kw)}"}


ORDER_BODY = {
    "lines": [{"product_id": str(uuid.uuid4()), "qty": 1}],
    "location": {"lat": 1, "lon": 2},
}


def make_settings(redis_url: str) -> Settings:
    return Settings(
        redis_url=redis_url,
        identity_url=UPSTREAMS["identity"],
        orders_url=UPSTREAMS["orders"],
        catalog_url=UPSTREAMS["catalog"],
        payments_url=UPSTREAMS["payments"],
        token_url=UPSTREAMS["identity"] + "/oauth/token",
        jwks_url="http://jwks.test/.well-known/jwks.json",
        client_secret="test-gateway-secret",
        telemetry_enabled=False,
    )


def verifier(keys: Keys) -> JwksVerifier:
    return JwksVerifier(
        "http://jwks.test/.well-known/jwks.json",
        http_client=keys.jwks.client(),
        min_refetch_interval=0,
    )


def client_for(app: object, peer: str = "203.0.113.9") -> httpx.AsyncClient:
    transport = httpx.ASGITransport(app=app, client=(peer, 40000))  # type: ignore[arg-type]
    return httpx.AsyncClient(transport=transport, base_url="http://gateway")
