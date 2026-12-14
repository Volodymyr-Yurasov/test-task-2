from datetime import UTC, datetime

import pytest
from aiormq.exceptions import AMQPConnectionError
from shopflow_common.messaging.consumer import (
    DEFAULT_RETRY_DELAYS,
    DeadLetter,
    EventConsumer,
    Retry,
    is_infrastructure_error,
    retry_decision,
)
from shopflow_common.messaging.dlq import replay_headers
from shopflow_common.messaging.inbox import Duplicate, Park, Process, decide_order
from sqlalchemy.exc import DBAPIError, IntegrityError, OperationalError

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


def test_retry_decision_five_handler_runs_then_dead_letter() -> None:
    # x-retry-count = retries so far; the failing run is attempt count+1.
    assert retry_decision({}, "orders", max_attempts=5) == Retry("orders.retry.1", 1)
    assert retry_decision({"x-retry-count": 1}, "orders", max_attempts=5) == Retry(
        "orders.retry.2", 2
    )
    assert retry_decision({"x-retry-count": "3"}, "orders", max_attempts=5) == Retry(
        "orders.retry.4", 4
    )
    # the 5th failure (4 retries already used) goes to the DLQ
    assert retry_decision({"x-retry-count": 4}, "orders", max_attempts=5) == DeadLetter(
        "orders.dlq"
    )
    assert retry_decision({"x-retry-count": 9}, "orders", max_attempts=5) == DeadLetter(
        "orders.dlq"
    )
    assert retry_decision({"x-retry-count": b"junk"}, "orders", max_attempts=5) == Retry(
        "orders.retry.1", 1
    )
    assert retry_decision({}, "orders", max_attempts=1) == DeadLetter("orders.dlq")


def test_default_retry_levels_match_spec() -> None:
    assert DEFAULT_RETRY_DELAYS == (1, 2, 4, 8)
    with pytest.raises(ValueError):
        EventConsumer("orders", None, {}, amqp_url="amqp://x", max_attempts=6)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("exc", "infra"),
    [
        (OperationalError("select", {}, Exception("conn")), True),
        (DBAPIError("select", {}, Exception("x"), connection_invalidated=True), True),
        (ConnectionRefusedError(), True),
        (AMQPConnectionError("down"), True),
        (TimeoutError(), True),
        (RuntimeError("bug"), False),
        (ValueError("bad"), False),
    ],
)
def test_infrastructure_error_classification(exc: BaseException, infra: bool) -> None:
    assert is_infrastructure_error(exc) is infra


def test_handler_side_integrity_error_is_a_handler_failure() -> None:
    err = IntegrityError("insert", {}, Exception("dup"))
    assert is_infrastructure_error(err)  # outside the handler: our own SQL
    assert not is_infrastructure_error(err, in_handler=True)  # handler logic error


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
