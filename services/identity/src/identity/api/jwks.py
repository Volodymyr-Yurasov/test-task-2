from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

router = APIRouter(tags=["jwks"])


@router.get("/.well-known/jwks.json")
async def jwks(request: Request) -> JSONResponse:
    """Publishes the next, active and retiring keys (never removed ones)."""
    snap = await request.app.state.keys.snapshot()
    return JSONResponse(snap.jwks, headers={"Cache-Control": "max-age=300"})
