"""Signing keys: encryption at rest, the rotation state machine, and a cached view for the API."""

import asyncio
import time
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, cast

from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from identity.db.models import SigningKey

# Other services cache the JWKS for up to 5 minutes, so a key must be published this long
# before it signs anything; an old key must outlive the longest access token (15 minutes).
ROTATE_MIN_PUBLISHED_SECONDS = 300
RETIRE_MIN_SECONDS = 900


class KeyState(StrEnum):
    next = "next"
    active = "active"
    retiring = "retiring"
    removed = "removed"


PUBLISHED = (KeyState.next, KeyState.active, KeyState.retiring)


class KeyTransitionError(Exception):
    pass


@dataclass(frozen=True)
class KeyInfo:
    kid: str
    state: KeyState
    state_changed_at: datetime


def _by_state(keys: Sequence[KeyInfo], state: KeyState) -> list[KeyInfo]:
    return [k for k in keys if k.state == state]


def plan_prepare(keys: Sequence[KeyInfo]) -> None:
    if _by_state(keys, KeyState.next):
        raise KeyTransitionError("a next key already exists; rotate it first")


def plan_rotate(keys: Sequence[KeyInfo], now: datetime, *, force: bool) -> dict[str, KeyState]:
    """next -> active and active -> retiring."""
    nxt = _by_state(keys, KeyState.next)
    if not nxt:
        raise KeyTransitionError("no next key; run prepare first")
    if _by_state(keys, KeyState.retiring):
        raise KeyTransitionError("a retiring key exists; retire it first")
    age = (now - nxt[0].state_changed_at).total_seconds()
    if age < ROTATE_MIN_PUBLISHED_SECONDS and not force:
        raise KeyTransitionError(
            f"next key published {age:.0f}s ago; JWKS caches need {ROTATE_MIN_PUBLISHED_SECONDS}s"
        )
    plan = {k.kid: KeyState.retiring for k in _by_state(keys, KeyState.active)}
    plan[nxt[0].kid] = KeyState.active
    return plan


def plan_retire(keys: Sequence[KeyInfo], now: datetime, *, force: bool) -> dict[str, KeyState]:
    """retiring -> removed."""
    retiring = _by_state(keys, KeyState.retiring)
    if not retiring:
        raise KeyTransitionError("no retiring key")
    for k in retiring:
        age = (now - k.state_changed_at).total_seconds()
        if age < RETIRE_MIN_SECONDS and not force:
            raise KeyTransitionError(
                f"key {k.kid} retiring for {age:.0f}s; tokens live up to {RETIRE_MIN_SECONDS}s"
            )
    return {k.kid: KeyState.removed for k in retiring}


class Kek:
    """Key-encryption key: Fernet-encrypts private PEMs stored in the database."""

    def __init__(self, key: str | bytes) -> None:
        self._fernet = Fernet(key)

    def encrypt(self, pem: bytes) -> bytes:
        return self._fernet.encrypt(pem)

    def decrypt(self, token: bytes) -> bytes:
        return self._fernet.decrypt(token)


def generate_kid() -> str:
    return f"key-{uuid.uuid4().hex[:8]}"


def generate_private_pem() -> bytes:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )


def load_private_key(pem: bytes) -> rsa.RSAPrivateKey:
    return cast(rsa.RSAPrivateKey, serialization.load_pem_private_key(pem, password=None))


def public_jwk(private_key: rsa.RSAPrivateKey, kid: str) -> dict[str, str]:
    jwk = cast(dict[str, str], RSAAlgorithm.to_jwk(private_key.public_key(), as_dict=True))
    return {"kty": "RSA", "alg": "RS256", "use": "sig", "kid": kid, "n": jwk["n"], "e": jwk["e"]}


def new_key_row(kid: str, pem: bytes, state: KeyState, kek: Kek) -> SigningKey:
    return SigningKey(
        kid=kid,
        state=state.value,
        private_pem_encrypted=kek.encrypt(pem),
        public_jwk=public_jwk(load_private_key(pem), kid),
    )


@dataclass(frozen=True)
class KeySnapshot:
    kid: str
    private_key: rsa.RSAPrivateKey
    jwks: dict[str, Any]


class KeyStore:
    """Reads key states from the DB through a short in-memory cache (default 10 s)."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        kek: Kek,
        ttl_seconds: float = 10,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._sessions = sessions
        self._kek = kek
        self._ttl = ttl_seconds
        self._clock = clock
        self._snap: KeySnapshot | None = None
        self._loaded_at = 0.0
        self._lock = asyncio.Lock()

    async def snapshot(self) -> KeySnapshot:
        if self._snap is not None and self._clock() - self._loaded_at < self._ttl:
            return self._snap
        async with self._lock:
            if self._snap is None or self._clock() - self._loaded_at >= self._ttl:
                self._snap = await self._load()
                self._loaded_at = self._clock()
            return self._snap

    async def _load(self) -> KeySnapshot:
        async with self._sessions() as s:
            rows = (
                (
                    await s.execute(
                        select(SigningKey)
                        .where(SigningKey.state.in_([k.value for k in PUBLISHED]))
                        .order_by(SigningKey.created_at, SigningKey.kid)
                    )
                )
                .scalars()
                .all()
            )
        active = [r for r in rows if r.state == KeyState.active.value]
        if len(active) != 1:
            raise RuntimeError(f"expected exactly one active signing key, found {len(active)}")
        key = load_private_key(self._kek.decrypt(active[0].private_pem_encrypted))
        return KeySnapshot(
            kid=active[0].kid, private_key=key, jwks={"keys": [r.public_jwk for r in rows]}
        )
