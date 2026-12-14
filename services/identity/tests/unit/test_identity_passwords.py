import pytest
from identity.domain.passwords import dummy_hash, hash_password, normalize_email, verify_password

pytestmark = pytest.mark.unit


def test_hash_is_argon2id_and_verifies():
    h = hash_password("correct-horse-1")
    assert h.startswith("$argon2id$")
    assert verify_password(h, "correct-horse-1")
    assert not verify_password(h, "wrong-password")


def test_hashes_are_salted():
    assert hash_password("same-password") != hash_password("same-password")


def test_verify_garbage_hash_is_false():
    assert not verify_password("not-a-hash", "whatever")


def test_dummy_hash_never_matches():
    assert dummy_hash().startswith("$argon2id$")
    assert not verify_password(dummy_hash(), "anything")


def test_email_normalised():
    assert normalize_email("  Alice@Example.COM ") == "alice@example.com"
