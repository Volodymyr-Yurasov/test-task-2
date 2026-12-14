from datetime import UTC, datetime, timedelta

import pytest
from identity.domain.keys import (
    KeyInfo,
    KeyState,
    KeyTransitionError,
    plan_prepare,
    plan_retire,
    plan_rotate,
)

pytestmark = pytest.mark.unit
NOW = datetime(2026, 1, 1, tzinfo=UTC)


def k(kid: str, state: KeyState, age_s: int) -> KeyInfo:
    return KeyInfo(kid, state, NOW - timedelta(seconds=age_s))


def test_prepare_refuses_when_next_exists():
    with pytest.raises(KeyTransitionError):
        plan_prepare([k("a", KeyState.active, 5000), k("b", KeyState.next, 10)])
    plan_prepare([k("a", KeyState.active, 5000)])  # ok


def test_rotate_swaps_next_and_active():
    keys = [k("a", KeyState.active, 5000), k("b", KeyState.next, 301)]
    assert plan_rotate(keys, NOW, force=False) == {"a": KeyState.retiring, "b": KeyState.active}


def test_rotate_refuses_if_next_published_less_than_300s():
    keys = [k("a", KeyState.active, 5000), k("b", KeyState.next, 299)]
    with pytest.raises(KeyTransitionError):
        plan_rotate(keys, NOW, force=False)
    assert plan_rotate(keys, NOW, force=True)["b"] == KeyState.active


def test_rotate_requires_next_and_no_existing_retiring_even_when_forced():
    with pytest.raises(KeyTransitionError):
        plan_rotate([k("a", KeyState.active, 5000)], NOW, force=True)
    keys = [k("a", KeyState.active, 9), k("b", KeyState.next, 999), k("c", KeyState.retiring, 9)]
    with pytest.raises(KeyTransitionError):
        plan_rotate(keys, NOW, force=True)


def test_rotate_without_active_only_promotes_next():
    assert plan_rotate([k("b", KeyState.next, 400)], NOW, force=False) == {"b": KeyState.active}


def test_retire_needs_900s():
    keys = [k("a", KeyState.retiring, 899), k("b", KeyState.active, 900)]
    with pytest.raises(KeyTransitionError):
        plan_retire(keys, NOW, force=False)
    assert plan_retire(keys, NOW, force=True) == {"a": KeyState.removed}
    keys = [k("a", KeyState.retiring, 900), k("b", KeyState.active, 900)]
    assert plan_retire(keys, NOW, force=False) == {"a": KeyState.removed}


def test_retire_without_retiring_key_fails():
    with pytest.raises(KeyTransitionError):
        plan_retire([k("b", KeyState.active, 900)], NOW, force=True)
