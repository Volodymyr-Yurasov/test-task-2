import asyncio
import json
import time
from urllib.parse import parse_qsl

import httpx
import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
from shopflow_common.auth.claims import Claims, InvalidToken
from shopflow_common.auth.deps import (
    current_claims,
    install_verifier,
    require_scopes,
    require_user,
)
from shopflow_common.auth.jwks import JwksVerifier
from shopflow_common.auth.service_client import ServiceTokenClient
from shopflow_common.auth.testing import (
    FakeJwksServer,
    generate_rsa_keypair,
    mint_token,
)
from shopflow_common.http import hmac as shmac
from shopflow_common.http.client import make_client

pytestmark = pytest.mark.unit

URL = "http://identity/.well-known/jwks.json"


def _verifier(server: FakeJwksServer, **kw: object) -> JwksVerifier:
    return JwksVerifier(URL, http_client=server.client(), **kw)  # type: ignore[arg-type]


async def test_verify_with_either_kid_during_rotation() -> None:
    k1, k2 = generate_rsa_keypair(), generate_rsa_keypair()
    server = FakeJwksServer((k1.public_key(), "k1"), (k2.public_key(), "k2"))
    v = _verifier(server)
    c1 = await v.verify(mint_token(k1, "k1", sub="u1", scopes=["a"], token_type="user"))
    c2 = await v.verify(mint_token(k2, "k2", sub="u2", scopes=["a", "b"], token_type="user"))
    assert c1.sub == "u1" and c1.scopes == frozenset({"a"})
    assert c2.scopes == frozenset({"a", "b"}) and c2.token_type == "user"
    assert server.fetch_count == 1


async def test_unknown_kid_triggers_single_refetch() -> None:
    k1, k2 = generate_rsa_keypair(), generate_rsa_keypair()
    server = FakeJwksServer((k1.public_key(), "k1"))
    v = _verifier(server)
    await v.verify(mint_token(k1, "k1", sub="u", token_type="user"))
    assert server.fetch_count == 1
    v2 = _verifier(server, min_refetch_interval=0)
    await v2.verify(mint_token(k1, "k1", sub="u", token_type="user"))
    server.set_keys((k1.public_key(), "k1"), (k2.public_key(), "k2"))  # rotation
    before = server.fetch_count
    await v2.verify(mint_token(k2, "k2", sub="u", token_type="user"))
    assert server.fetch_count == before + 1
    # a truly unknown kid: one refetch, then rejected
    ghost = generate_rsa_keypair()
    before = server.fetch_count
    with pytest.raises(InvalidToken):
        await v2.verify(mint_token(ghost, "ghost", sub="u", token_type="user"))
    assert server.fetch_count == before + 1


async def test_unknown_kid_refetch_rate_limited() -> None:
    k1 = generate_rsa_keypair()
    server = FakeJwksServer((k1.public_key(), "k1"))
    v = _verifier(server)  # min_refetch_interval=30
    ghost = generate_rsa_keypair()
    for _ in range(3):
        with pytest.raises(InvalidToken):
            await v.verify(mint_token(ghost, "ghost", sub="u", token_type="user"))
    assert server.fetch_count == 1


async def test_concurrent_unknown_kid_single_fetch() -> None:
    k1 = generate_rsa_keypair()
    server = FakeJwksServer((k1.public_key(), "k1"))
    server.delay = 0.05
    v = _verifier(server)
    token = mint_token(k1, "k1", sub="u", token_type="user")
    results = await asyncio.gather(*(v.verify(token) for _ in range(50)))
    assert len(results) == 50
    assert server.fetch_count == 1


async def test_rejects_hs256_and_none_alg() -> None:
    import base64

    import jwt

    k1 = generate_rsa_keypair()
    server = FakeJwksServer((k1.public_key(), "k1"))
    v = _verifier(server)
    now = int(time.time())
    claims = {
        "iss": "shopflow-identity", "aud": "shopflow", "sub": "u", "scope": "",
        "token_type": "user", "jti": "j", "iat": now, "exp": now + 100,
    }  # fmt: skip
    hs = jwt.encode(claims, "x" * 40, algorithm="HS256", headers={"kid": "k1"})
    with pytest.raises(InvalidToken):
        await v.verify(hs)

    def b64(d: dict[str, object]) -> str:
        return base64.urlsafe_b64encode(json.dumps(d).encode()).rstrip(b"=").decode()

    none_tok = f"{b64({'alg': 'none', 'typ': 'JWT', 'kid': 'k1'})}.{b64(claims)}."
    with pytest.raises(InvalidToken):
        await v.verify(none_tok)
    assert server.fetch_count == 0  # rejected before any key lookup


async def test_expired_token_rejected() -> None:
    k1 = generate_rsa_keypair()
    v = _verifier(FakeJwksServer((k1.public_key(), "k1")))
    tok = mint_token(k1, "k1", sub="u", token_type="user", ttl=-120)
    with pytest.raises(InvalidToken):
        await v.verify(tok)


async def test_wrong_audience_rejected() -> None:
    k1 = generate_rsa_keypair()
    v = _verifier(FakeJwksServer((k1.public_key(), "k1")))
    with pytest.raises(InvalidToken):
        await v.verify(mint_token(k1, "k1", sub="u", token_type="user", aud="other"))
    with pytest.raises(InvalidToken):
        await v.verify(mint_token(k1, "k1", sub="u", token_type="user", iss="evil"))


async def test_missing_required_claim_rejected() -> None:
    k1 = generate_rsa_keypair()
    v = _verifier(FakeJwksServer((k1.public_key(), "k1")))
    with pytest.raises(InvalidToken):
        await v.verify(mint_token(k1, "k1", sub="u", token_type="user", iat=None))
    with pytest.raises(InvalidToken):
        await v.verify(mint_token(k1, "k1", sub="u", token_type="bogus"))


async def test_jwks_outage_uses_cache_then_fails() -> None:
    k1 = generate_rsa_keypair()
    server = FakeJwksServer((k1.public_key(), "k1"))
    v = _verifier(server, min_refetch_interval=0)
    tok = mint_token(k1, "k1", sub="u", token_type="user")
    await v.verify(tok)
    server.fail = True
    await v.verify(tok)  # cached key still valid
    with pytest.raises(InvalidToken):
        await v.verify(mint_token(k1, "other", sub="u", token_type="user"))
    cold = _verifier(server)
    with pytest.raises(InvalidToken):
        await cold.verify(tok)


_USER = Depends(require_user())
_SCOPED = Depends(require_scopes("x:read", "x:write"))
_ANY = Depends(current_claims)


class _Clock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t


async def test_jwks_outage_uses_stale_keys_within_max_stale() -> None:
    k1 = generate_rsa_keypair()
    server = FakeJwksServer((k1.public_key(), "k1"))
    clock = _Clock()
    v = _verifier(server, clock=clock, max_stale=3600)
    tok = mint_token(k1, "k1", sub="u", token_type="user")
    await v.verify(tok)
    server.fail = True
    clock.t += 301  # TTL expired, refresh now fails
    assert (await v.verify(tok)).sub == "u"
    # an unknown kid is never validated by stale keys
    with pytest.raises(InvalidToken):
        await v.verify(mint_token(k1, "unknown", sub="u", token_type="user"))


async def test_jwks_outage_beyond_max_stale_rejects() -> None:
    k1 = generate_rsa_keypair()
    server = FakeJwksServer((k1.public_key(), "k1"))
    clock = _Clock()
    v = _verifier(server, clock=clock, max_stale=3600)
    tok = mint_token(k1, "k1", sub="u", token_type="user")
    await v.verify(tok)
    server.fail = True
    clock.t += 3601
    with pytest.raises(InvalidToken):
        await v.verify(tok)


def _app(v: JwksVerifier) -> FastAPI:
    app = FastAPI()
    install_verifier(app, v)

    @app.get("/any")
    async def any_(c: Claims = _ANY) -> dict[str, str]:
        return {"sub": c.sub}

    @app.get("/user")
    async def user(c: Claims = _USER) -> dict[str, str]:
        return {"sub": c.sub}

    @app.get("/scoped")
    async def scoped(c: Claims = _SCOPED) -> dict[str, str]:
        return {"sub": c.sub}

    return app


def _bearer(t: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {t}"}


def test_missing_scope_403() -> None:
    k1 = generate_rsa_keypair()
    v = _verifier(FakeJwksServer((k1.public_key(), "k1")))
    with TestClient(_app(v)) as c:
        tok = mint_token(k1, "k1", sub="u", scopes=["x:read"], token_type="user")
        r = c.get("/scoped", headers=_bearer(tok))
        assert r.status_code == 403 and r.json()["detail"] == "insufficient_scope"
        ok = mint_token(k1, "k1", sub="svc", scopes=["x:read", "x:write"], token_type="service")
        assert c.get("/scoped", headers=_bearer(ok)).status_code == 200


def test_require_user_rejects_service_token() -> None:
    k1 = generate_rsa_keypair()
    v = _verifier(FakeJwksServer((k1.public_key(), "k1")))
    with TestClient(_app(v)) as c:
        svc = mint_token(k1, "k1", sub="svc", token_type="service")
        assert c.get("/user", headers=_bearer(svc)).status_code == 403
        usr = mint_token(k1, "k1", sub="u1", token_type="user")
        assert c.get("/user", headers=_bearer(usr)).status_code == 200
        assert c.get("/any", headers=_bearer(svc)).status_code == 200


def test_missing_bearer_401_with_www_authenticate() -> None:
    k1 = generate_rsa_keypair()
    v = _verifier(FakeJwksServer((k1.public_key(), "k1")))
    with TestClient(_app(v)) as c:
        for headers in ({}, {"Authorization": "Basic abc"}, _bearer("garbage")):
            r = c.get("/any", headers=headers)
            assert r.status_code == 401
            assert r.headers["www-authenticate"] == "Bearer"
            assert r.json()["detail"] == "invalid_token"


def test_hmac_roundtrip_and_constants() -> None:
    assert shmac.SIGNATURE_HEADER == "X-Signature"
    assert shmac.TIMESTAMP_HEADER == "X-Timestamp"
    sig = shmac.sign(b"body", 1000, b"k")
    assert shmac.verify(b"body", 1000, sig, b"k", now=1000)
    assert not shmac.verify(b"body", 1000, sig, b"other", now=1000)


def test_hmac_rejects_stale_timestamp() -> None:
    sig = shmac.sign(b"body", 1000, b"k")
    assert shmac.verify(b"body", 1000, sig, b"k", now=1300)
    assert not shmac.verify(b"body", 1000, sig, b"k", now=1301)
    assert not shmac.verify(b"body", 1000, sig, b"k", now=699)  # future-dated


def test_hmac_rejects_tampered_body() -> None:
    sig = shmac.sign(b"body", 1000, b"k")
    assert not shmac.verify(b"bodY", 1000, sig, b"k", now=1000)
    assert not shmac.verify(b"body", 1001, sig, b"k", now=1001)


def _token_server(counter: list[int], expires_in: int = 900) -> httpx.MockTransport:
    def handle(request: httpx.Request) -> httpx.Response:
        counter.append(1)
        form = dict(parse_qsl(request.content.decode()))
        assert form["grant_type"] == "client_credentials"
        assert form["client_id"] == "orders"
        assert form["scope"] == "catalog:read payments:write"
        return httpx.Response(
            200, json={"access_token": f"tok{len(counter)}", "expires_in": expires_in}
        )

    return httpx.MockTransport(handle)


def _stc(transport: httpx.MockTransport) -> ServiceTokenClient:
    return ServiceTokenClient(
        "http://identity/token", "orders", "s3cret", ["catalog:read", "payments:write"],
        http_client=httpx.AsyncClient(transport=transport),
    )  # fmt: skip


async def test_service_token_cached_and_refreshed_near_expiry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[int] = []
    stc = _stc(_token_server(calls, expires_in=900))
    assert await stc.token() == "tok1"
    assert await stc.token() == "tok1"
    assert len(calls) == 1
    real = time.time()
    monkeypatch.setattr(time, "time", lambda: real + 900 - 59)  # inside exp-60s window
    assert await stc.token() == "tok2"
    stc.invalidate()
    assert await stc.token() == "tok3"


async def test_service_token_singleflight() -> None:
    calls: list[int] = []
    stc = _stc(_token_server(calls))
    toks = await asyncio.gather(*(stc.token() for _ in range(20)))
    assert set(toks) == {"tok1"} and len(calls) == 1


async def test_client_retries_once_on_401() -> None:
    token_calls: list[int] = []
    stc = _stc(_token_server(token_calls))
    seen: list[str] = []

    def api(request: httpx.Request) -> httpx.Response:
        auth = request.headers["authorization"]
        seen.append(auth)
        return httpx.Response(401 if auth == "Bearer tok1" else 200)

    client = make_client("http://catalog", stc, transport=httpx.MockTransport(api))
    r = await client.get("/products")
    assert r.status_code == 200
    assert seen == ["Bearer tok1", "Bearer tok2"]

    # persistent 401 -> only one retry, then the 401 is returned
    seen.clear()

    def always_401(request: httpx.Request) -> httpx.Response:
        seen.append("x")
        return httpx.Response(401)

    client2 = make_client("http://catalog", stc, transport=httpx.MockTransport(always_401))
    assert (await client2.get("/p")).status_code == 401
    assert len(seen) == 2


async def test_cancelled_leader_does_not_starve_waiters() -> None:
    k1 = generate_rsa_keypair()
    server = FakeJwksServer((k1.public_key(), "k1"))
    server.delay = 0.1
    v = _verifier(server)
    tok = mint_token(k1, "k1", sub="u", token_type="user")
    leader = asyncio.create_task(v.verify(tok))
    await asyncio.sleep(0.02)
    waiter = asyncio.create_task(v.verify(tok))
    await asyncio.sleep(0.02)
    leader.cancel()
    with pytest.raises(asyncio.CancelledError):
        await leader
    assert (await waiter).sub == "u"
    assert server.fetch_count == 1


@pytest.mark.parametrize(
    "document",
    [
        {},
        [],
        "nope",
        {"keys": "x"},
        {"keys": [1, None]},
        {"keys": [{"kty": "RSA", "kid": "k1"}]},  # missing n/e
        {"keys": []},  # zero usable keys must not wipe the cache
    ],
)
async def test_malformed_jwks_keeps_cached_keys(document: object) -> None:
    k1 = generate_rsa_keypair()
    server = FakeJwksServer((k1.public_key(), "k1"))
    clock = _Clock()
    v = _verifier(server, clock=clock, max_stale=3600)
    tok = mint_token(k1, "k1", sub="u", token_type="user")
    await v.verify(tok)
    server.document = document  # type: ignore[assignment]
    clock.t += 301  # TTL expired -> refresh returns garbage
    assert (await v.verify(tok)).sub == "u"
    clock.t += 31  # past the refetch interval: a second garbage fetch, cache still kept
    assert (await v.verify(tok)).sub == "u"


def test_hmac_non_ascii_signature_returns_false() -> None:
    assert shmac.verify(b"b", 1000, "é" * 64, b"k", now=1000) is False
    assert shmac.verify(b"b", 1000, "zz-not-hex", b"k", now=1000) is False


def test_hmac_verify_headers() -> None:
    sig = shmac.sign(b"body", 1000, b"k")
    good = {shmac.SIGNATURE_HEADER: sig, shmac.TIMESTAMP_HEADER: "1000"}
    assert shmac.verify_headers(b"body", good, b"k", now=1000) is True
    assert shmac.verify_headers(b"body", {k.lower(): v for k, v in good.items()}, b"k", now=1000)
    assert shmac.verify_headers(b"body", {}, b"k", now=1000) is False
    for bad_ts in ("abc", "1e3", "-5", "99999999999999999999", "", " 1000", "１０００"):
        h = {shmac.SIGNATURE_HEADER: sig, shmac.TIMESTAMP_HEADER: bad_ts}
        assert shmac.verify_headers(b"body", h, b"k", now=1000) is False
    h = {shmac.SIGNATURE_HEADER: "é", shmac.TIMESTAMP_HEADER: "1000"}
    assert shmac.verify_headers(b"body", h, b"k", now=1000) is False
