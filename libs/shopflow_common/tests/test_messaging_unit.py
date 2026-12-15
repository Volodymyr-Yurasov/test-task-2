from datetime import UTC, datetime
from pathlib import Path

import pytest
from aiormq.exceptions import AMQPConnectionError, ChannelClosed
from asyncpg.exceptions._base import DataError as AsyncpgClientDataError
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
from sqlalchemy.exc import (
    DataError,
    DBAPIError,
    IntegrityError,
    InterfaceError,
    InternalError,
    OperationalError,
    ProgrammingError,
)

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


def _wrapped(
    cls: type[DBAPIError], cause: BaseException, sqlstate: str | None = None
) -> DBAPIError:
    """A SQLAlchemy error shaped like the asyncpg dialect's: orig carries sqlstate and is
    chained (`raise translated from driver_error`) to the driver exception."""
    orig = Exception(str(cause))
    orig.__cause__ = cause
    orig.sqlstate = sqlstate  # type: ignore[attr-defined]
    return cls("stmt", {}, orig)


@pytest.mark.parametrize(
    ("exc", "infra"),
    [
        # connection-level: never counted
        (_wrapped(OperationalError, Exception("conn"), "08006"), True),
        (_wrapped(OperationalError, Exception("admin shutdown"), "57P01"), True),
        (_wrapped(OperationalError, Exception("too many connections"), "53300"), True),
        (_wrapped(InterfaceError, Exception("connection is closed")), True),
        (DBAPIError("select", {}, Exception("x"), connection_invalidated=True), True),
        (ConnectionRefusedError(), True),
        (TimeoutError(), True),
        (AMQPConnectionError("down"), True),
        (ChannelClosed(), True),
        # deterministic consumer-side errors: counted -> retry -> DLQ
        (_wrapped(InterfaceError, AsyncpgClientDataError("out of int32 range")), False),
        (_wrapped(OperationalError, Exception("deadlock"), "40P01"), False),
        (_wrapped(DataError, Exception("nul byte"), "22P05"), False),
        (_wrapped(IntegrityError, Exception("dup"), "23505"), False),
        (_wrapped(ProgrammingError, Exception("no table"), "42P01"), False),
        (_wrapped(InternalError, Exception("txn aborted"), "25P02"), False),
        (RuntimeError("bug"), False),
        (ValueError("bad"), False),
    ],
)
def test_infrastructure_error_is_connection_level_only(exc: BaseException, infra: bool) -> None:
    assert is_infrastructure_error(exc) is infra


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


def test_dlq_cli_builds_url_from_the_service_broker_secret(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from shopflow_common.messaging.dlq_cli import secret_amqp_url

    monkeypatch.setenv("SECRETS_DIR", str(tmp_path))
    assert secret_amqp_url("notifications") is None  # no secret mounted: caller must pass a URL
    (tmp_path / "rabbit_notifications_password").write_text("p@ss/word\n")
    assert secret_amqp_url("notifications") == ("amqp://notifications:p%40ss%2Fword@rabbitmq:5672/")
