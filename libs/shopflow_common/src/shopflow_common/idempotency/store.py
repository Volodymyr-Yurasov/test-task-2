"""Idempotency store: first-writer-wins on (principal, key), replay afterwards."""

import hashlib
import json
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from shopflow_common.idempotency.models import IdempotencyTables


@dataclass(frozen=True)
class New:
    """First time this key is seen: run the business logic, then `complete`."""


@dataclass(frozen=True)
class Replay:
    """Same key and same request already completed: return the stored response."""

    status: int
    body: Any


@dataclass(frozen=True)
class Mismatch:
    """Same key reused with a different request."""


@dataclass(frozen=True)
class InProgress:
    """Row exists but is not completed (only reachable if a caller broke the contract)."""


type Begin = New | Replay | Mismatch | InProgress


def request_hash(method: str, path: str, body: bytes) -> str:
    """sha256 hex of `METHOD\\npath\\n` + canonical body (sorted-key compact JSON if parseable)."""
    try:
        canonical = json.dumps(
            json.loads(body), sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode()
    except ValueError:  # includes JSONDecodeError and UnicodeDecodeError
        canonical = body
    digest = hashlib.sha256()
    digest.update(f"{method.upper()}\n{path}\n".encode())
    digest.update(canonical)
    return digest.hexdigest()


class IdempotencyStore:
    """Idempotency keys stored in the service's own DB. NEVER commits.

    Contract: `begin`, the business write and `complete` MUST run in ONE transaction owned by
    the caller. Then a parallel duplicate's `INSERT ... ON CONFLICT DO NOTHING` blocks on the
    first transaction's uncommitted row; after the first commits it sees `completed` and gets
    `Replay`. If the first rolls back, the duplicate's insert succeeds and it gets `New`.
    `InProgress` is a defensive path for a row committed as in_progress by a caller that broke
    this contract.
    """

    def __init__(self, tables: IdempotencyTables) -> None:
        self._t = tables.keys

    async def begin(self, session: AsyncSession, principal: str, key: str, req_hash: str) -> Begin:
        t = self._t
        inserted = (
            await session.execute(
                insert(t)
                .values(principal=principal, key=key, request_hash=req_hash)
                .on_conflict_do_nothing(index_elements=[t.c.principal, t.c.key])
                .returning(t.c.principal)
            )
        ).first()
        if inserted is not None:
            return New()
        row = (
            await session.execute(
                select(t.c.request_hash, t.c.status, t.c.response_status, t.c.response_body)
                .where(t.c.principal == principal, t.c.key == key)
                .with_for_update()
            )
        ).first()
        if row is None:  # pruned between the insert and the select
            return await self.begin(session, principal, key, req_hash)
        if row.request_hash != req_hash:
            return Mismatch()
        if row.status == "completed":
            return Replay(status=row.response_status, body=row.response_body)
        return InProgress()

    async def complete(
        self, session: AsyncSession, principal: str, key: str, status: int, body: Any
    ) -> None:
        t = self._t
        await session.execute(
            update(t)
            .where(t.c.principal == principal, t.c.key == key)
            .values(status="completed", response_status=status, response_body=body)
        )

    async def prune(
        self, session: AsyncSession, older_than: timedelta = timedelta(hours=24)
    ) -> int:
        t = self._t
        result = await session.execute(delete(t).where(t.c.created_at < func.now() - older_than))
        return result.rowcount  # type: ignore[attr-defined,no-any-return]
