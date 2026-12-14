"""Key rotation CLI: python -m identity.keys_cli {status,prepare,rotate,retire} [--force]

Lifecycle: prepare (new key published as `next`) -> rotate (next becomes active, the old
active becomes retiring; it is still published) -> retire (retiring is removed from JWKS).
"""

import argparse
import asyncio
import sys
from collections.abc import Sequence
from datetime import UTC, datetime

from shopflow_common.db import make_engine, session_factory
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from identity.db.models import SigningKey
from identity.domain.keys import (
    Kek,
    KeyInfo,
    KeyState,
    KeyTransitionError,
    generate_kid,
    generate_private_pem,
    new_key_row,
    plan_prepare,
    plan_retire,
    plan_rotate,
)
from identity.settings import Settings


async def _lock_keys(session: AsyncSession) -> list[SigningKey]:
    rows = await session.execute(
        select(SigningKey)
        .where(SigningKey.state != "removed")
        .order_by(SigningKey.created_at)
        .with_for_update()
    )
    return list(rows.scalars())


def _infos(rows: Sequence[SigningKey]) -> list[KeyInfo]:
    return [KeyInfo(r.kid, KeyState(r.state), r.state_changed_at) for r in rows]


async def _apply(session: AsyncSession, plan: dict[str, KeyState]) -> None:
    # retiring/removed first so the one-per-state unique indexes are never violated midway
    order = {KeyState.removed: 0, KeyState.retiring: 1, KeyState.active: 2, KeyState.next: 3}
    for kid, state in sorted(plan.items(), key=lambda kv: order[kv[1]]):
        await session.execute(
            update(SigningKey)
            .where(SigningKey.kid == kid)
            .values(state=state.value, state_changed_at=datetime.now(UTC))
        )


async def run(argv: Sequence[str], settings: Settings | None = None) -> int:
    ap = argparse.ArgumentParser(prog="identity.keys_cli")
    ap.add_argument("command", choices=["status", "prepare", "rotate", "retire"])
    ap.add_argument("--force", action="store_true", help="skip the time checks (tests, demos)")
    args = ap.parse_args(list(argv))
    settings = settings or Settings()
    engine = make_engine(settings.resolved_database_url())
    try:
        async with session_factory(engine)() as session, session.begin():
            rows = await _lock_keys(session)
            infos = _infos(rows)
            now = datetime.now(UTC)
            try:
                if args.command == "prepare":
                    plan_prepare(infos)
                    kid = generate_kid()
                    session.add(
                        new_key_row(
                            kid, generate_private_pem(), KeyState.next, Kek(settings.read_kek())
                        )
                    )
                    print(f"prepared {kid} as next")
                elif args.command == "rotate":
                    plan = plan_rotate(infos, now, force=args.force)
                    await _apply(session, plan)
                    print("rotated: " + ", ".join(f"{k} -> {v.value}" for k, v in plan.items()))
                elif args.command == "retire":
                    plan = plan_retire(infos, now, force=args.force)
                    await _apply(session, plan)
                    print("retired: " + ", ".join(plan))
                else:
                    for r in rows:
                        print(f"{r.kid}\t{r.state}\tsince {r.state_changed_at.isoformat()}")
            except KeyTransitionError as exc:
                print(f"refused: {exc}", file=sys.stderr)
                return 1
        return 0
    finally:
        await engine.dispose()


def main() -> None:
    raise SystemExit(asyncio.run(run(sys.argv[1:])))


if __name__ == "__main__":
    main()
