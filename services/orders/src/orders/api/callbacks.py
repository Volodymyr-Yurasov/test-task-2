"""Signed payment callbacks from payments (webhook): POST /internal/payments/callback.

Checks, in order: bearer token with scope orders:callback; HMAC-SHA256 over the RAW body bytes
with |now - X-Timestamp| <= 300 s (401 otherwise); envelope/payload validation (422, including
an unknown ``kind``). Then ONE transaction: insert processed_callbacks (ON CONFLICT DO NOTHING;
a duplicate returns 200 doing nothing), lock the saga and feed it ``PaymentCallback``.
HTTP is never called inline: a command that becomes due is picked up by the runner.
"""

from typing import Annotated, Any

import structlog
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from pydantic import ValidationError
from shopflow_common.auth import Claims
from shopflow_common.auth.deps import require_scopes
from shopflow_common.events.envelope import EventEnvelope
from shopflow_common.events.payments import PaymentCallbackV1
from shopflow_common.http.hmac import verify_headers
from sqlalchemy.dialects.postgresql import insert

from orders.db.models import ProcessedCallbackRow
from orders.domain.saga import PaymentCallback
from orders.saga_store import advance, lock_saga

log = structlog.get_logger("orders.callbacks")

router = APIRouter(prefix="/internal/payments", tags=["internal"])

Caller = Annotated[Claims, Depends(require_scopes("orders:callback"))]


def _invalid(detail: Any) -> JSONResponse:
    return JSONResponse({"detail": detail}, status_code=422)


@router.post("/callback")
async def payment_callback(request: Request, _: Caller) -> Response:
    settings = request.app.state.settings
    raw = await request.body()  # verify the exact bytes that were signed
    now = request.app.state.clock()
    if not verify_headers(
        raw,
        request.headers,
        settings.resolved_hmac_key(),
        max_skew=settings.callback_max_skew_seconds,
        now=int(now.timestamp()),
    ):
        log.warning("callback_rejected", reason="bad_signature_or_timestamp")
        raise HTTPException(401, "invalid_signature")
    try:
        envelope = EventEnvelope[PaymentCallbackV1].model_validate_json(raw)
    except ValidationError as exc:
        return _invalid(exc.errors(include_url=False, include_context=False, include_input=False))
    if envelope.type != "payment.callback" or envelope.version != 1:
        return _invalid("unexpected_event_type")
    p = envelope.payload

    async with request.app.state.sessions() as session, session.begin():
        inserted = (
            await session.execute(
                insert(ProcessedCallbackRow)
                .values(callback_id=p.callback_id)
                .on_conflict_do_nothing(index_elements=[ProcessedCallbackRow.callback_id])
                .returning(ProcessedCallbackRow.callback_id)
            )
        ).scalar_one_or_none()
        if inserted is None:
            log.info("callback_duplicate", callback_id=str(p.callback_id))
            return JSONResponse({"status": "duplicate"}, status_code=200)
        row = await lock_saga(session, p.order_id)
        if row is None:
            await session.rollback()
            return JSONResponse({"detail": "order_not_found"}, status_code=404)
        done = await advance(
            session,
            row,
            PaymentCallback(
                kind=p.kind,
                callback_id=str(p.callback_id),
                payment_id=p.payment_id,
                amount_cents=p.amount_cents,
            ),
            now,
        )
    done.commit_effects()
    return JSONResponse({"status": "accepted", "saga_status": done.state.status.name})
