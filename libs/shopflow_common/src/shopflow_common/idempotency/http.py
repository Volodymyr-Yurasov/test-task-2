"""FastAPI helpers: Idempotency-Key dependency and mapping of `Begin` results to responses."""

from dataclasses import dataclass

from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse, Response

from shopflow_common.idempotency.models import MAX_KEY_LENGTH
from shopflow_common.idempotency.store import (
    Begin,
    InProgress,
    Mismatch,
    Replay,
    request_hash,
)

HEADER = "Idempotency-Key"


@dataclass(frozen=True)
class IdempotencyContext:
    key: str
    request_hash: str


async def idempotency_context(request: Request) -> IdempotencyContext:
    key = request.headers.get(HEADER, "")
    if not key:
        raise HTTPException(status_code=400, detail="Idempotency-Key header is required")
    if len(key) > MAX_KEY_LENGTH:
        raise HTTPException(
            status_code=400, detail=f"Idempotency-Key must be at most {MAX_KEY_LENGTH} characters"
        )
    body = await request.body()
    return IdempotencyContext(key, request_hash(request.method, request.url.path, body))


def begin_result_to_response(result: Begin) -> Response | None:
    """None for `New` (caller proceeds); otherwise the response to return immediately."""
    match result:
        case Replay(status=status, body=body):
            return JSONResponse(body, status_code=status, headers={"Idempotent-Replayed": "true"})
        case Mismatch():
            return JSONResponse(
                {"detail": "Idempotency-Key reused with a different request body"},
                status_code=422,
            )
        case InProgress():
            return JSONResponse(
                {"detail": "A request with this Idempotency-Key is still in progress"},
                status_code=409,
                headers={"Retry-After": "1"},
            )
        case _:
            return None
