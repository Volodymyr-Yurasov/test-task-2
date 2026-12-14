from datetime import UTC, datetime

import pytest
from shopflow_common.messaging.consumer import DeadLetter, Retry, retry_decision
from shopflow_common.messaging.dlq import replay_headers
from shopflow_common.messaging.inbox import Duplicate, Park, Process, decide_order

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    ("last", "seq", "expected"),
    [
        (0, 1, Process()),
        (4, 5, Process()),
        (0, 2, Park()),
        (3, 9, Park()),
        (3, 3, Duplicate()),
        (3, 1, Duplicate()),
        (0, 0, Duplicate()),
    ],
)
def test_decide_order(last: int, seq: int, expected: object) -> None:
    assert decide_order(last, seq) == expected


def test_retry_decision_walks_levels_then_dead_letters() -> None:
    assert retry_decision({}, "orders", max_attempts=5) == Retry("orders.retry.1", 1)
    assert retry_decision({"x-retry-count": 1}, "orders", max_attempts=5) == Retry(
        "orders.retry.2", 2
    )
    assert retry_decision({"x-retry-count": "4"}, "orders", max_attempts=5) == Retry(
        "orders.retry.5", 5
    )
    assert retry_decision({"x-retry-count": 5}, "orders", max_attempts=5) == DeadLetter(
        "orders.dlq"
    )
    assert retry_decision({"x-retry-count": 9}, "orders", max_attempts=5) == DeadLetter(
        "orders.dlq"
    )
    assert retry_decision({"x-retry-count": b"junk"}, "orders", max_attempts=5) == Retry(
        "orders.retry.1", 1
    )
    assert retry_decision({}, "orders", max_attempts=0) == DeadLetter("orders.dlq")


def test_replay_headers_strip_retry_and_death_info() -> None:
    headers = {
        "traceparent": "00-x",
        "x-retry-count": 5,
        "x-death-reason": "gap",
        "x-failed-at": datetime.now(UTC).isoformat(),
        "x-death": [{"queue": "orders.retry.1"}],
        "x-first-death-queue": "orders.retry.1",
        "x-first-death-reason": "expired",
        "x-first-death-exchange": "shopflow.retry",
        "x-last-death-queue": "orders.retry.5",
        "x-last-death-reason": "expired",
        "x-last-death-exchange": "shopflow.retry",
    }
    assert replay_headers(headers) == {"traceparent": "00-x"}
    assert "x-retry-count" in headers  # input not mutated
