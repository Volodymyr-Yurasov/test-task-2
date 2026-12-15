"""Runtime chaos config shared by api and worker through a single DB row (cached briefly).

The CHAOS_* env is the baseline: every payments-api start writes it to the row
(apply_defaults), and PUT /admin/chaos overrides it until the next api start. The
worker only reads the row (and seeds it from its own env if no api has started yet).
"""

import time
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments.domain.chaos import ChaosConfig

_FIELDS = tuple(ChaosConfig.model_fields)
_ENSURE = text(
    f"INSERT INTO chaos_config (id, {', '.join(_FIELDS)}) "
    f"VALUES (1, {', '.join(':' + f for f in _FIELDS)}) ON CONFLICT (id) DO NOTHING"
)
_RESET = text(
    f"INSERT INTO chaos_config (id, {', '.join(_FIELDS)}) "
    f"VALUES (1, {', '.join(':' + f for f in _FIELDS)}) "
    f"ON CONFLICT (id) DO UPDATE SET {', '.join(f'{f} = EXCLUDED.{f}' for f in _FIELDS)}"
)
_SELECT = text(f"SELECT {', '.join(_FIELDS)} FROM chaos_config WHERE id = 1 FOR UPDATE")
_UPDATE = text(f"UPDATE chaos_config SET {', '.join(f'{f} = :{f}' for f in _FIELDS)} WHERE id = 1")


class ChaosStore:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        defaults: ChaosConfig,
        ttl: float = 1.0,
    ) -> None:
        self._sessions = sessions
        self._defaults = defaults
        self._ttl = ttl
        self._cached: ChaosConfig = defaults
        self._fetched_at = float("-inf")

    @property
    def cached(self) -> ChaosConfig:
        """Last loaded value without I/O (what the webhook sink's duplicate rate reads)."""
        return self._cached

    async def _load(self, session: AsyncSession) -> ChaosConfig:
        await session.execute(_ENSURE, self._defaults.model_dump())
        row = (await session.execute(_SELECT)).mappings().one()
        return ChaosConfig(**row)

    async def apply_defaults(self) -> ChaosConfig:
        """Reset the shared row to the env baseline, dropping runtime overrides (api start)."""
        async with self._sessions() as session, session.begin():
            await session.execute(_RESET, self._defaults.model_dump())
        self._cached = self._defaults
        self._fetched_at = time.monotonic()
        return self._defaults

    async def get(self) -> ChaosConfig:
        if time.monotonic() - self._fetched_at < self._ttl:
            return self._cached
        async with self._sessions() as session, session.begin():
            self._cached = await self._load(session)
        self._fetched_at = time.monotonic()
        return self._cached

    async def update(self, changes: dict[str, Any]) -> ChaosConfig:
        """Apply a partial update; raises pydantic.ValidationError on out-of-range values."""
        async with self._sessions() as session, session.begin():
            current = await self._load(session)
            new = ChaosConfig(**{**current.model_dump(), **changes})
            await session.execute(_UPDATE, new.model_dump())
        self._cached = new
        self._fetched_at = time.monotonic()
        return new
