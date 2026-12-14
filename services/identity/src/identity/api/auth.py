import uuid
from typing import Annotated

import structlog
from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import AfterValidator, BaseModel, Field, StringConstraints
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from identity.db.models import User
from identity.domain import refresh as refresh_tokens
from identity.domain.clientip import client_ip
from identity.domain.passwords import (
    dummy_hash,
    hash_password_async,
    normalize_email,
    verify_password_async,
)
from identity.domain.tokens import issue_token

log = structlog.get_logger(__name__)
router = APIRouter(prefix="/auth", tags=["auth"])

Email = Annotated[
    str,
    StringConstraints(max_length=254, pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$"),
    AfterValidator(normalize_email),
]


class RegisterRequest(BaseModel):
    email: Email
    password: str = Field(min_length=8, max_length=128)


class LoginRequest(BaseModel):
    email: Annotated[
        str, StringConstraints(min_length=1, max_length=254), AfterValidator(normalize_email)
    ]
    password: str = Field(min_length=1, max_length=128)


class RefreshRequest(BaseModel):
    refresh_token: str = Field(min_length=1, max_length=256)


def _invalid_credentials() -> HTTPException:
    return HTTPException(status_code=401, detail="invalid_credentials")


def _token_pair(request: Request, access: str, refresh: str) -> dict[str, object]:
    return {
        "access_token": access,
        "refresh_token": refresh,
        "token_type": "Bearer",
        "expires_in": request.app.state.settings.access_ttl_seconds,
    }


async def _access_token(request: Request, user_id: uuid.UUID) -> str:
    st = request.app.state
    snap = await st.keys.snapshot()
    return issue_token(
        private_key=snap.private_key,
        kid=snap.kid,
        sub=str(user_id),
        scope="user",
        token_type="user",
        ttl=st.settings.access_ttl_seconds,
        issuer=st.settings.issuer,
        audience=st.settings.audience,
    )


@router.post("/register", status_code=201)
async def register(body: RegisterRequest, request: Request) -> dict[str, str]:
    password_hash = await hash_password_async(body.password)
    user = User(id=uuid.uuid4(), email=body.email, password_hash=password_hash)
    try:
        async with request.app.state.sessions() as session, session.begin():
            session.add(user)
    except IntegrityError:
        raise HTTPException(status_code=409, detail="email_already_registered") from None
    return {"id": str(user.id), "email": user.email}


@router.post("/login")
async def login(body: LoginRequest, request: Request) -> dict[str, object]:
    st = request.app.state
    settings = st.settings
    ip = client_ip(
        request.client.host if request.client else None, request.headers.get("x-forwarded-for")
    )
    fail_key = f"login_fail:{ip}:{body.email}"

    # Reserve an attempt ATOMICALLY before touching the password: INCR (+ EXPIRE NX, so the
    # window starts at the first attempt) in one MULTI. A read-then-check scheme would let a
    # parallel burst all read a low count while argon2 runs. Nothing below depends on whether
    # the email exists, so a locked response reveals nothing about it.
    pipe = st.redis.pipeline(transaction=True)
    pipe.incr(fail_key)
    pipe.expire(fail_key, settings.login_window_seconds, nx=True)
    attempts = int((await pipe.execute())[0])
    if attempts > settings.login_max_failures:
        ttl = await st.redis.ttl(fail_key)
        raise HTTPException(
            status_code=429,
            detail="too_many_attempts",
            headers={"Retry-After": str(max(int(ttl), 1))},
        )

    async with st.sessions() as session:
        user = (
            await session.execute(select(User).where(User.email == body.email))
        ).scalar_one_or_none()
    # Unknown email: still verify against a dummy hash so timing does not reveal existence.
    ok = await verify_password_async(user.password_hash if user else dummy_hash(), body.password)
    if user is None or not ok:
        raise _invalid_credentials()
    # Only failures count: give the reserved attempt back (never below 0). A successful login
    # deliberately does NOT reset the counter to 0. Resetting would be an oracle: an attacker
    # holding one valid account could interleave logins to wipe their guess count. The window
    # simply expires.
    if int(await st.redis.decr(fail_key)) < 0:
        await st.redis.incr(fail_key)

    async with st.sessions() as session, session.begin():
        refresh = await refresh_tokens.create(
            session, user_id=user.id, ttl_seconds=settings.refresh_ttl_seconds
        )
    return _token_pair(request, await _access_token(request, user.id), refresh)


@router.post("/refresh")
async def refresh(body: RefreshRequest, request: Request) -> dict[str, object]:
    st = request.app.state
    result: refresh_tokens.Rotated | refresh_tokens.Reuse | refresh_tokens.Invalid
    async with st.sessions() as session, session.begin():
        result = await refresh_tokens.consume(session, body.refresh_token)
        new_raw = None
        if isinstance(result, refresh_tokens.Rotated):
            new_raw = await refresh_tokens.create(
                session,
                user_id=result.user_id,
                ttl_seconds=st.settings.refresh_ttl_seconds,
                family_id=result.family_id,
                parent_id=result.id,
            )
    # The transaction above is committed here (also after a reuse, persisting the
    # family revocation); only now is the failure reported.
    if new_raw is None or not isinstance(result, refresh_tokens.Rotated):
        raise HTTPException(status_code=401, detail="invalid_grant")
    return _token_pair(request, await _access_token(request, result.user_id), new_raw)


@router.post("/logout", status_code=204)
async def logout(body: RefreshRequest, request: Request) -> Response:
    async with request.app.state.sessions() as session, session.begin():
        await refresh_tokens.logout(session, body.refresh_token)
    return Response(status_code=204)
