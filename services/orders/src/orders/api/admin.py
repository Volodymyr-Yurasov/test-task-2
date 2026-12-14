"""Saga admin (scope admin:saga): list stuck/skipped sagas, force a retry."""

from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from shopflow_common.auth import Claims
from shopflow_common.auth.deps import require_scopes
from sqlalchemy import text

router = APIRouter(prefix="/admin/sagas", tags=["admin"])

Admin = Annotated[Claims, Depends(require_scopes("admin:saga"))]

_LIST = """
SELECT s.order_id, s.status, s.step, s.state ->> 'failure_reason' AS failure_reason,
       s.next_run_at, s.lease_until, s.lease_owner, s.updated_at, o.status AS order_status,
       COALESCE(sk.skipped, '{}') AS skipped_steps
FROM sagas s
JOIN orders o ON o.id = s.order_id
LEFT JOIN LATERAL (
    SELECT array_agg(st.step ORDER BY st.id) AS skipped
    FROM saga_steps st WHERE st.order_id = s.order_id AND st.outcome = 'skipped'
) sk ON true
WHERE (NOT :stuck OR (s.status IN ('RUNNING', 'COMPENSATING')
                      AND s.updated_at < now() - make_interval(secs => :stuck_after)))
  AND (NOT :skipped OR sk.skipped IS NOT NULL)
ORDER BY s.updated_at DESC
LIMIT :limit
"""


def _iso(v: Any) -> Any:
    return None if v is None else v.isoformat()


@router.get("")
async def list_sagas(
    request: Request,
    _: Admin,
    stuck: bool = False,
    skipped: bool = False,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> list[dict[str, Any]]:
    """``stuck``: not terminal and not updated for 5 min. ``skipped``: a compensation step
    was skipped (e.g. a REFUND refused) - money-relevant, needs a human.

    A COMPENSATING saga whose order is CANCELLED is a late VOID/REFUND after cancellation:
    the order stays cancelled (see ``order_status``).
    """
    async with request.app.state.sessions() as session:
        rows = await session.execute(
            text(_LIST),
            {
                "stuck": stuck,
                "skipped": skipped,
                "stuck_after": request.app.state.settings.stuck_after_seconds,
                "limit": limit,
            },
        )
        return [
            {
                "order_id": str(m["order_id"]),
                "status": m["status"],
                "step": m["step"],
                "order_status": m["order_status"],
                "failure_reason": m["failure_reason"],
                "next_run_at": _iso(m["next_run_at"]),
                "lease_until": _iso(m["lease_until"]),
                "lease_owner": m["lease_owner"],
                "updated_at": _iso(m["updated_at"]),
                "skipped_steps": list(m["skipped_steps"]),
            }
            for m in rows.mappings().all()
        ]


@router.post("/{order_id}/retry")
async def retry_saga(order_id: UUID, request: Request, _: Admin) -> dict[str, Any]:
    async with request.app.state.sessions() as session, session.begin():
        row = (
            await session.execute(
                text(
                    "UPDATE sagas SET next_run_at = now(), updated_at = now() "
                    "WHERE order_id = :o AND status IN ('RUNNING', 'COMPENSATING') "
                    "RETURNING next_run_at"
                ),
                {"o": order_id},
            )
        ).first()
        if row is None:
            exists = (
                await session.execute(
                    text("SELECT 1 FROM sagas WHERE order_id = :o"), {"o": order_id}
                )
            ).first()
            if exists is None:
                raise HTTPException(404, "saga_not_found")
            raise HTTPException(409, "saga_terminal")
    return {"order_id": str(order_id), "next_run_at": row[0].isoformat()}
