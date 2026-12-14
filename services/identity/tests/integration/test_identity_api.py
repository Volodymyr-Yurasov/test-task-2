import asyncio
import hashlib
from pathlib import Path

import httpx
import jwt
import pytest
from identity import keys_cli
from identity.settings import Settings
from identity_support import PASSWORD, client_secret, login, register
from shopflow_common.auth import InvalidToken, JwksVerifier
from sqlalchemy import text

pytestmark = pytest.mark.integration

JWKS = "http://identity/.well-known/jwks.json"


def verifier(client: httpx.AsyncClient) -> JwksVerifier:
    return JwksVerifier(JWKS, http_client=client, min_refetch_interval=0)


async def test_register_duplicate_409(client):
    user = await register(client, "Dup@Example.com")
    assert user["email"] == "dup@example.com" and user["id"]
    r = await client.post("/auth/register", json={"email": "dup@example.COM", "password": PASSWORD})
    assert r.status_code == 409


async def test_register_validates_password_length(client):
    for pw in ("short", "x" * 129):
        r = await client.post("/auth/register", json={"email": "a@b.co", "password": pw})
        assert r.status_code == 422


async def test_login_wrong_password_and_unknown_email_identical_401(client):
    await register(client, "real@example.com")
    bad = await client.post(
        "/auth/login", json={"email": "real@example.com", "password": "wrong-password"}
    )
    unknown = await client.post(
        "/auth/login", json={"email": "ghost@example.com", "password": "wrong-password"}
    )
    assert bad.status_code == unknown.status_code == 401
    assert bad.json() == unknown.json() == {"detail": "invalid_credentials"}


async def test_login_response_shape_and_claims(client):
    user = await register(client, "shape@example.com")
    body = await login(client, "shape@example.com")
    assert body["token_type"] == "Bearer" and body["expires_in"] == 900
    claims = jwt.decode(body["access_token"], options={"verify_signature": False})
    assert claims["sub"] == user["id"] and claims["scope"] == "user"
    assert claims["token_type"] == "user" and claims["exp"] - claims["iat"] == 900


async def test_refresh_rotation_returns_new_pair(client):
    await register(client, "rot@example.com")
    first = await login(client, "rot@example.com")
    r = await client.post("/auth/refresh", json={"refresh_token": first["refresh_token"]})
    assert r.status_code == 200
    second = r.json()
    assert second["refresh_token"] != first["refresh_token"]
    assert second["access_token"] != first["access_token"]
    assert second["expires_in"] == 900
    r = await client.post("/auth/refresh", json={"refresh_token": second["refresh_token"]})
    assert r.status_code == 200


async def test_reused_refresh_revokes_family(client, db):
    await register(client, "reuse@example.com")
    first = await login(client, "reuse@example.com")
    second = (
        await client.post("/auth/refresh", json={"refresh_token": first["refresh_token"]})
    ).json()
    r = await client.post("/auth/refresh", json={"refresh_token": first["refresh_token"]})
    assert r.status_code == 401 and r.json() == {"detail": "invalid_grant"}
    # The legitimate descendant is dead too: the whole family was revoked.
    r = await client.post("/auth/refresh", json={"refresh_token": second["refresh_token"]})
    assert r.status_code == 401
    async with db() as s:
        rows = (await s.execute(text("SELECT revoked_at FROM refresh_tokens"))).all()
    assert len(rows) == 2 and all(row.revoked_at is not None for row in rows)


async def test_concurrent_refresh_same_token(client):
    await register(client, "race@example.com")
    first = await login(client, "race@example.com")
    body = {"refresh_token": first["refresh_token"]}
    rs = await asyncio.gather(*(client.post("/auth/refresh", json=body) for _ in range(2)))
    assert sorted(r.status_code for r in rs) == [200, 401]


async def test_unknown_refresh_token_401_and_logout_revokes_family(client):
    r = await client.post("/auth/refresh", json={"refresh_token": "nope"})
    assert r.status_code == 401
    await register(client, "out@example.com")
    pair = await login(client, "out@example.com")
    r = await client.post("/auth/logout", json={"refresh_token": pair["refresh_token"]})
    assert r.status_code == 204
    r = await client.post("/auth/refresh", json={"refresh_token": pair["refresh_token"]})
    assert r.status_code == 401
    r = await client.post("/auth/logout", json={"refresh_token": "unknown"})
    assert r.status_code == 204


async def test_refresh_token_not_stored_in_plaintext(client, db):
    await register(client, "hash@example.com")
    pair = await login(client, "hash@example.com")
    async with db() as s:
        hashes = [r[0] for r in (await s.execute(text("SELECT token_hash FROM refresh_tokens")))]
    assert hashes == [hashlib.sha256(pair["refresh_token"].encode()).hexdigest()]
    assert pair["refresh_token"] not in hashes


async def test_login_bruteforce_locks_after_5(client):
    await register(client, "brute@example.com")
    xff = {"X-Forwarded-For": "203.0.113.9"}
    for _ in range(5):
        r = await client.post(
            "/auth/login",
            json={"email": "Brute@example.com", "password": "wrong-password"},
            headers=xff,
        )
        assert r.status_code == 401
    # Locked: even the correct password is refused, before the password is checked.
    r = await client.post(
        "/auth/login", json={"email": "brute@example.com", "password": PASSWORD}, headers=xff
    )
    assert r.status_code == 429 and int(r.headers["Retry-After"]) > 0
    # An unknown email locks identically (no existence hint).
    for _ in range(5):
        await client.post(
            "/auth/login", json={"email": "ghost@example.com", "password": "x" * 9}, headers=xff
        )
    ghost = await client.post(
        "/auth/login", json={"email": "ghost@example.com", "password": "x" * 9}, headers=xff
    )
    assert ghost.status_code == 429
    # A different client IP is not affected.
    other = await client.post(
        "/auth/login",
        json={"email": "brute@example.com", "password": PASSWORD},
        headers={"X-Forwarded-For": "203.0.113.10"},
    )
    assert other.status_code == 200


async def test_login_bruteforce_parallel_burst_is_bounded(client):
    await register(client, "burst@example.com")
    body = {"email": "burst@example.com", "password": "wrong-password"}
    xff = {"X-Forwarded-For": "203.0.113.50"}
    rs = await asyncio.gather(
        *(client.post("/auth/login", json=body, headers=xff) for _ in range(20))
    )
    codes = [r.status_code for r in rs]
    assert codes.count(401) <= 5 and codes.count(401) + codes.count(429) == 20, codes
    assert codes.count(429) >= 15


async def test_jwks_publishes_two_keys_and_tokens_verify_with_shopflow_common_verifier(
    client, secrets_dir
):
    r = await client.get("/.well-known/jwks.json")
    assert r.headers["cache-control"] == "max-age=300"
    keys = r.json()["keys"]
    assert sorted(k["kid"] for k in keys) == ["key-1", "key-2"]
    assert all(k["kty"] == "RSA" and k["alg"] == "RS256" and k["use"] == "sig" for k in keys)

    user = await register(client, "jwks@example.com")
    access = (await login(client, "jwks@example.com"))["access_token"]
    claims = await verifier(client).verify(access)
    assert claims.sub == user["id"] and claims.token_type == "user"

    svc = await client.post(
        "/oauth/token",
        data={
            "grant_type": "client_credentials",
            "client_id": "orders",
            "client_secret": client_secret(secrets_dir, "orders"),
        },
    )
    claims = await verifier(client).verify(svc.json()["access_token"])
    assert claims.sub == "orders" and claims.token_type == "service"
    assert claims.scopes == {"catalog:reserve", "catalog:read", "payments:write"}


async def test_service_token_scopes_and_invalid_scope(client, secrets_dir):
    def form(name: str, **extra: str) -> dict[str, str]:
        return {
            "grant_type": "client_credentials",
            "client_id": name,
            "client_secret": client_secret(secrets_dir, name),
            **extra,
        }

    r = await client.post("/oauth/token", data=form("orders", scope="payments:write"))
    assert r.status_code == 200
    body = r.json()
    assert body["scope"] == "payments:write" and body["token_type"] == "Bearer"
    assert body["expires_in"] == 900

    r = await client.post("/oauth/token", data=form("orders", scope="payments:write admin:dlq"))
    assert r.status_code == 400 and r.json() == {"error": "invalid_scope"}

    r = await client.post("/oauth/token", data=form("ops"))
    assert set(r.json()["scope"].split()) == {"admin:dlq", "admin:saga", "admin:chaos"}

    bad = form("orders") | {"client_secret": "wrong"}
    r = await client.post("/oauth/token", data=bad)
    assert r.status_code == 401 and r.json() == {"error": "invalid_client"}
    r = await client.post("/oauth/token", data=form("orders") | {"client_id": "nobody"})
    assert r.status_code == 401 and r.json() == {"error": "invalid_client"}

    r = await client.post("/oauth/token", data=form("orders") | {"grant_type": "password"})
    assert r.status_code == 400 and r.json() == {"error": "unsupported_grant_type"}


async def test_notifications_client_cannot_get_payments_scope(client, secrets_dir):
    form = {
        "grant_type": "client_credentials",
        "client_id": "notifications",
        "client_secret": client_secret(secrets_dir, "notifications"),
    }
    r = await client.post("/oauth/token", data=form | {"scope": "payments:read"})
    assert r.status_code == 400 and r.json() == {"error": "invalid_scope"}
    r = await client.post("/oauth/token", data=form)
    assert r.status_code == 200 and r.json()["scope"] == ""


async def test_rotation_old_kid_still_valid(client, settings: Settings):
    await register(client, "kid@example.com")
    old = (await login(client, "kid@example.com"))["access_token"]
    assert jwt.get_unverified_header(old)["kid"] == "key-1"
    assert await keys_cli.run(["rotate", "--force"], settings) == 0
    new = (await login(client, "kid@example.com"))["access_token"]
    assert jwt.get_unverified_header(new)["kid"] == "key-2"
    v = verifier(client)
    await v.verify(old)  # key-1 is retiring but still published
    await v.verify(new)


async def test_rotate_then_retire_keys_cli(client, settings: Settings):
    await register(client, "cli@example.com")
    old = (await login(client, "cli@example.com"))["access_token"]
    # Without --force the freshly published next key may not become active yet.
    assert await keys_cli.run(["rotate"], settings) != 0
    assert await keys_cli.run(["retire"], settings) != 0  # nothing retiring
    assert await keys_cli.run(["status"], settings) == 0

    assert await keys_cli.run(["rotate", "--force"], settings) == 0
    assert await keys_cli.run(["retire"], settings) != 0  # retiring for < 900 s
    kids = {k["kid"] for k in (await client.get("/.well-known/jwks.json")).json()["keys"]}
    assert kids == {"key-1", "key-2"}

    assert await keys_cli.run(["retire", "--force"], settings) == 0
    kids = {k["kid"] for k in (await client.get("/.well-known/jwks.json")).json()["keys"]}
    assert kids == {"key-2"}
    with pytest.raises(InvalidToken):
        await verifier(client).verify(old)

    assert await keys_cli.run(["prepare"], settings) == 0
    assert await keys_cli.run(["prepare"], settings) != 0  # next already exists
    keys = (await client.get("/.well-known/jwks.json")).json()["keys"]
    assert len(keys) == 2
    new_access = (await login(client, "cli@example.com"))["access_token"]
    assert jwt.get_unverified_header(new_access)["kid"] == "key-2"


async def test_health_and_metrics(client):
    assert (await client.get("/health/live")).status_code == 200
    r = await client.get("/health/ready")
    assert r.status_code == 200 and r.json()["checks"] == {"db": "ok", "redis": "ok"}
    assert (await client.get("/metrics")).status_code == 200


def test_seed_secret_dir_fixture_is_path(secrets_dir: Path):
    assert (secrets_dir / "jwt_kek").exists()
