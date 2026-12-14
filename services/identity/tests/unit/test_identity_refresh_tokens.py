import base64
import hashlib

import pytest
from identity.domain.refresh import hash_token, new_refresh_token

pytestmark = pytest.mark.unit


def test_token_is_32_random_bytes_urlsafe_and_hash_is_sha256_hex():
    raw, digest = new_refresh_token()
    assert len(base64.urlsafe_b64decode(raw + "=")) == 32
    assert digest == hashlib.sha256(raw.encode()).hexdigest() == hash_token(raw)
    assert new_refresh_token()[0] != raw
