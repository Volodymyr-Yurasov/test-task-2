"""Refresh tokens: opaque, single-use, rotated within a family; only sha256 is stored."""

import base64
import hashlib
import logging
import secrets
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import structlog
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from identity.db.models import RefreshToken

log = structlog.get_logger(__name__)


def hash_token(raw: str) -> str:
    return hashlib.sha256(raw.encode()).hexdigest()


def new_refresh_token() -> tuple[str, str]:
    """(raw token for the client, sha256 hex for the database)."""
    raw = base64.urlsafe_b64encode(secrets.token_bytes(32)).rstrip(b"=").decode()
    return raw, hash_token(raw)


async def create(
    session: AsyncSession,
    *,
    user_id: uuid.UUID,
    ttl_seconds: int,
    family_id: uuid.UUID | None = None,
    parent_id: uuid.UUID | None = None,
) -> str:
    raw, digest = new_refresh_token()
    session.add(
        RefreshToken(
            id=uuid.uuid4(),
            family_id=family_id or uuid.uuid4(),
            user_id=user_id,
            token_hash=digest,
            parent_id=parent_id,
            expires_at=datetime.now(UTC) + timedelta(seconds=ttl_seconds),
        )
    )
    await session.flush()
    return raw


@dataclass(frozen=True)
class Rotated:
    id: uuid.UUID
    family_id: uuid.UUID
    user_id: uuid.UUID


class Reuse:
    """The token was already used or revoked: the family has been revoked."""


class Invalid:
    """Unknown or expired token."""


async def revoke_family(session: AsyncSession, family_id: uuid.UUID) -> None:
    await session.execute(
        update(RefreshToken)
        .where(RefreshToken.family_id == family_id, RefreshToken.revoked_at.is_(None))
        .values(revoked_at=func.now())
    )


async def consume(session: AsyncSession, raw: str) -> Rotated | Reuse | Invalid:
    """Atomically mark the token used. The caller must COMMIT the session afterwards: for a
    reuse the family revocation has to be persisted even though the request fails."""
    digest = hash_token(raw)
    # One atomic statement: of two concurrent requests with the same token exactly one
    # matches the WHERE clause; the other waits on the row lock, re-evaluates and gets 0 rows.
    row = (
        await session.execute(
            update(RefreshToken)
            .where(
                RefreshToken.token_hash == digest,
                RefreshToken.used_at.is_(None),
                RefreshToken.revoked_at.is_(None),
                RefreshToken.expires_at > func.now(),
            )
            .values(used_at=func.now())
            .returning(RefreshToken.id, RefreshToken.family_id, RefreshToken.user_id)
        )
    ).first()
    if row is not None:
        return Rotated(id=row.id, family_id=row.family_id, user_id=row.user_id)

    existing = (
        await session.execute(
            select(
                RefreshToken.family_id,
                RefreshToken.user_id,
                RefreshToken.used_at,
                RefreshToken.revoked_at,
            ).where(RefreshToken.token_hash == digest)
        )
    ).first()
    if existing is None or (existing.used_at is None and existing.revoked_at is None):
        return Invalid()  # unknown, or simply expired
    await revoke_family(session, existing.family_id)
    log.log(
        logging.WARNING,
        "refresh_token_reuse_detected",
        security=True,
        family_id=str(existing.family_id),
        user_id=str(existing.user_id),
    )
    return Reuse()


async def logout(session: AsyncSession, raw: str) -> None:
    family = (
        await session.execute(
            select(RefreshToken.family_id).where(RefreshToken.token_hash == hash_token(raw))
        )
    ).scalar_one_or_none()
    if family is not None:
        await revoke_family(session, family)
