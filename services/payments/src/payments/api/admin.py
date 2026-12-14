"""Chaos admin API (scope admin:chaos, used by the e2e tests)."""

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from shopflow_common.auth import Claims
from shopflow_common.auth.deps import require_scopes

from payments.domain.chaos import MAX_LATENCY_MS, ChaosConfig

router = APIRouter(prefix="/admin/chaos", tags=["admin"])
Admin = Annotated[Claims, Depends(require_scopes("admin:chaos"))]


class ChaosPatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    latency_p50_ms: float | None = Field(None, ge=0, le=MAX_LATENCY_MS)
    latency_p99_ms: float | None = Field(None, ge=0, le=MAX_LATENCY_MS)
    error_rate: float | None = Field(None, ge=0, le=1)
    timeout_rate: float | None = Field(None, ge=0, le=1)
    duplicate_callback_rate: float | None = Field(None, ge=0, le=1)
    fail_authorize: bool | None = None


@router.get("")
async def get_chaos(request: Request, _: Admin) -> dict[str, Any]:
    cfg: ChaosConfig = await request.app.state.chaos.get()
    return cfg.model_dump()


@router.put("", response_model=None)
async def put_chaos(body: ChaosPatch, request: Request, _: Admin) -> dict[str, Any] | JSONResponse:
    changes = body.model_dump(exclude_none=True)
    try:
        cfg: ChaosConfig = await request.app.state.chaos.update(changes)
        return cfg.model_dump()
    except ValidationError as exc:
        return JSONResponse(
            {"detail": exc.errors(include_url=False, include_context=False, include_input=False)},
            status_code=422,
        )
