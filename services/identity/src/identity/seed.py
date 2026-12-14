"""Idempotent seed: initial signing keys and the service OAuth clients.

Run after migrations: python -m identity.seed
"""

import asyncio
import logging

import structlog
from shopflow_common.config import read_secret
from shopflow_common.db import make_engine, session_factory
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from identity.db.models import OAuthClient, SigningKey
from identity.domain.keys import Kek, KeyState, new_key_row
from identity.domain.passwords import hash_password, verify_password
from identity.settings import Settings

log = structlog.get_logger(__name__)

CLIENT_SCOPES: dict[str, list[str]] = {
    "orders": ["catalog:reserve", "catalog:read", "payments:write"],
    "payments": ["orders:callback"],
    "gateway": ["orders:read", "payments:read", "catalog:read"],
    "catalog": [],
    "notifications": [],
    "ops": ["admin:dlq", "admin:saga", "admin:chaos"],
}


def _pem(name: str) -> bytes:
    return read_secret(name).encode()


async def run_seed(sessions: async_sessionmaker[AsyncSession], kek: Kek) -> None:
    async with sessions() as session, session.begin():
        # Lock-free idempotency: only seed keys into an empty table.
        count = (await session.execute(select(func.count()).select_from(SigningKey))).scalar_one()
        if count == 0:
            session.add(new_key_row("key-1", _pem("jwt_key_1.pem"), KeyState.active, kek))
            session.add(new_key_row("key-2", _pem("jwt_key_2.pem"), KeyState.next, kek))
            log.info("seeded_signing_keys")
        for name, scopes in CLIENT_SCOPES.items():
            secret = read_secret(f"client_{name}_secret")
            existing = (
                await session.execute(select(OAuthClient).where(OAuthClient.client_id == name))
            ).scalar_one_or_none()
            # Only re-hash when the secret changed (argon2 salts make hashes non-comparable).
            secret_hash = (
                existing.secret_hash
                if existing is not None and verify_password(existing.secret_hash, secret)
                else hash_password(secret)
            )
            stmt = insert(OAuthClient).values(
                client_id=name, secret_hash=secret_hash, allowed_scopes=scopes
            )
            await session.execute(
                stmt.on_conflict_do_update(
                    index_elements=[OAuthClient.client_id],
                    set_={"secret_hash": secret_hash, "allowed_scopes": scopes},
                )
            )


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    settings = Settings()
    engine = make_engine(settings.resolved_database_url())
    try:
        await run_seed(session_factory(engine), Kek(settings.read_kek()))
    finally:
        await engine.dispose()
    print("identity seed complete")


if __name__ == "__main__":
    asyncio.run(main())
