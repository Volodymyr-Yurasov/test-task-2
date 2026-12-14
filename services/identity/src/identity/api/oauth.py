from typing import Annotated

from fastapi import APIRouter, Form, Request
from fastapi.responses import JSONResponse
from sqlalchemy import select

from identity.db.models import OAuthClient
from identity.domain.passwords import dummy_hash, verify_password_async
from identity.domain.tokens import issue_token

router = APIRouter(prefix="/oauth", tags=["oauth"])


def _error(status: int, error: str) -> JSONResponse:
    return JSONResponse({"error": error}, status_code=status, headers={"Cache-Control": "no-store"})


@router.post("/token")
async def token(
    request: Request,
    grant_type: Annotated[str | None, Form()] = None,
    client_id: Annotated[str | None, Form()] = None,
    client_secret: Annotated[str | None, Form()] = None,
    scope: Annotated[str | None, Form()] = None,
) -> JSONResponse:
    st = request.app.state
    if grant_type != "client_credentials":
        return _error(400, "unsupported_grant_type")
    client = None
    if client_id and len(client_id) <= 64:
        async with st.sessions() as session:
            client = (
                await session.execute(select(OAuthClient).where(OAuthClient.client_id == client_id))
            ).scalar_one_or_none()
    ok = await verify_password_async(
        client.secret_hash if client else dummy_hash(), client_secret or ""
    )
    if client is None or not ok:
        return _error(401, "invalid_client")

    allowed = set(client.allowed_scopes)
    requested = scope.split() if scope else sorted(allowed)
    if not set(requested) <= allowed:
        return _error(400, "invalid_scope")
    granted = " ".join(dict.fromkeys(requested))

    snap = await st.keys.snapshot()
    access = issue_token(
        private_key=snap.private_key,
        kid=snap.kid,
        sub=client.client_id,
        scope=granted,
        token_type="service",
        ttl=st.settings.access_ttl_seconds,
        issuer=st.settings.issuer,
        audience=st.settings.audience,
    )
    return JSONResponse(
        {
            "access_token": access,
            "token_type": "Bearer",
            "expires_in": st.settings.access_ttl_seconds,
            "scope": granted,
        },
        headers={"Cache-Control": "no-store"},
    )
