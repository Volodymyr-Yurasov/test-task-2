"""FastAPI dependencies. The verifier lives on ``app.state.jwt_verifier``."""

from collections.abc import Awaitable, Callable

import structlog
from fastapi import FastAPI, HTTPException, Request

from shopflow_common.auth.claims import Claims, InvalidToken
from shopflow_common.auth.jwks import JwksVerifier

log = structlog.get_logger(__name__)


def install_verifier(app: FastAPI, verifier: JwksVerifier) -> None:
    app.state.jwt_verifier = verifier


def _unauthorized() -> HTTPException:
    return HTTPException(401, "invalid_token", headers={"WWW-Authenticate": "Bearer"})


async def current_claims(request: Request) -> Claims:
    header = request.headers.get("authorization", "")
    scheme, _, token = header.partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        log.info("auth_rejected", reason="missing bearer token")
        raise _unauthorized()
    verifier: JwksVerifier = request.app.state.jwt_verifier
    try:
        return await verifier.verify(token.strip())
    except InvalidToken as exc:
        log.info("auth_rejected", reason=exc.reason)
        raise _unauthorized() from None


def require_user() -> Callable[[Request], Awaitable[Claims]]:
    async def dependency(request: Request) -> Claims:
        claims = await current_claims(request)
        if claims.token_type != "user":
            raise HTTPException(403, "user_token_required")
        return claims

    return dependency


def require_scopes(*scopes: str) -> Callable[[Request], Awaitable[Claims]]:
    required = frozenset(scopes)

    async def dependency(request: Request) -> Claims:
        claims = await current_claims(request)
        if not required <= claims.scopes:
            log.info("insufficient_scope", sub=claims.sub, missing=sorted(required - claims.scopes))
            raise HTTPException(403, "insufficient_scope")
        return claims

    return dependency
