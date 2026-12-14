import jwt
import pytest
from identity.domain.tokens import issue_token
from shopflow_common.auth.testing import generate_rsa_keypair

pytestmark = pytest.mark.unit


def test_token_follows_common_format():
    key = generate_rsa_keypair()
    tok = issue_token(
        private_key=key, kid="k1", sub="u1", scope="user", token_type="user",
        ttl=900, issuer="shopflow-identity", audience="shopflow",
    )  # fmt: skip
    assert jwt.get_unverified_header(tok) == {"alg": "RS256", "typ": "JWT", "kid": "k1"}
    claims = jwt.decode(
        tok, key.public_key(), algorithms=["RS256"], audience="shopflow", issuer="shopflow-identity"
    )
    assert claims["sub"] == "u1" and claims["scope"] == "user" and claims["token_type"] == "user"
    assert claims["exp"] - claims["iat"] == 900 and claims["jti"]
