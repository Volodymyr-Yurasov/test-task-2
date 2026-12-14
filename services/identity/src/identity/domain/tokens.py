"""Access token issuing (format defined by shopflow_common.auth)."""

import time
import uuid
from typing import Literal

import jwt
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPrivateKey


def issue_token(
    *,
    private_key: RSAPrivateKey,
    kid: str,
    sub: str,
    scope: str,
    token_type: Literal["user", "service"],
    ttl: int,
    issuer: str,
    audience: str,
) -> str:
    now = int(time.time())
    claims = {
        "iss": issuer,
        "aud": audience,
        "sub": sub,
        "scope": scope,
        "token_type": token_type,
        "jti": str(uuid.uuid4()),
        "iat": now,
        "exp": now + ttl,
    }
    return jwt.encode(claims, private_key, algorithm="RS256", headers={"kid": kid})
