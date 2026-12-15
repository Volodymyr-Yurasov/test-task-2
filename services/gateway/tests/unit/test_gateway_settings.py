import pytest
from gateway.settings import RateLimitOverride, Settings
from pydantic import ValidationError

pytestmark = pytest.mark.unit

SUB = "0193f1d2-0000-7000-8000-00000000e2e0"


def test_no_overrides_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("RATE_LIMIT_OVERRIDES", raising=False)
    s = Settings()
    assert s.rate_limit_overrides == {}
    assert s.user_limits(SUB) == (100, 10)


def test_empty_env_means_no_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    # docker-compose passes `${RATE_LIMIT_OVERRIDES:-}`: an empty string when unset.
    monkeypatch.setenv("RATE_LIMIT_OVERRIDES", "")
    assert Settings().rate_limit_overrides == {}


def test_override_from_env_applies_to_that_subject_only(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RATE_LIMIT_OVERRIDES", f'{{"{SUB}": {{"all": 1000, "post_orders": 500}}}}')
    monkeypatch.setenv("RATE_LIMIT_POST_ORDERS", "7")
    s = Settings()
    assert s.rate_limit_overrides == {SUB: RateLimitOverride(all=1000, post_orders=500)}
    assert s.user_limits(SUB) == (1000, 500)
    assert s.user_limits("someone-else") == (100, 7)


def test_partial_override_keeps_the_other_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RATE_LIMIT_OVERRIDES", f'{{"{SUB}": {{"post_orders": 50}}}}')
    assert Settings().user_limits(SUB) == (100, 50)


@pytest.mark.parametrize(
    "raw",
    [
        "not json",
        '{"u": {"all": 0}}',  # a limit must be >= 1
        '{"u": {"everything": 5}}',  # unknown limit name
        '["u"]',
    ],
)
def test_invalid_overrides_fail_at_startup(monkeypatch: pytest.MonkeyPatch, raw: str) -> None:
    monkeypatch.setenv("RATE_LIMIT_OVERRIDES", raw)
    with pytest.raises((ValidationError, ValueError)):
        Settings()
