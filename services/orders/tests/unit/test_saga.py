import dataclasses
from datetime import UTC, datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest
from orders.domain.saga import (
    MAX_FORWARD_ATTEMPTS,
    STEP_TIMEOUT,
    Command,
    DeadlineExpired,
    PaymentCallback,
    ReservationExpired,
    SagaInput,
    SagaState,
    SagaStatus,
    Step,
    StepFailed,
    StepSucceeded,
    backoff,
    decide,
    start_saga,
)

pytestmark = pytest.mark.unit

T0 = datetime(2026, 12, 14, 12, 0, 0, tzinfo=UTC)
ORDER_ID = UUID("01900000-0000-7000-8000-000000000001")
RES_ID = UUID("01900000-0000-7000-8000-0000000000aa")
PAY_ID = UUID("01900000-0000-7000-8000-0000000000bb")
AMOUNT = 4200

_cb_counter = 0


def cb(
    kind: str, payment_id: UUID | None = PAY_ID, callback_id: str | None = None
) -> PaymentCallback:
    global _cb_counter
    _cb_counter += 1
    return PaymentCallback(
        kind=kind,
        callback_id=callback_id or f"cb-{_cb_counter}",
        payment_id=payment_id,
        amount_cents=AMOUNT,
    )


def steps(cmds: list[Command]) -> list[Step]:
    return [c.step for c in cmds]


# ---------------------------------------------------------------- forward-path drivers


def at_reserve() -> SagaState:
    state, _ = start_saga(ORDER_ID, AMOUNT, T0)
    return state


def at_authorize() -> SagaState:
    state, _ = decide(at_reserve(), StepSucceeded(Step.RESERVE, reservation_id=RES_ID), T0)
    return state


def at_await_auth() -> SagaState:
    state, _ = decide(at_authorize(), StepSucceeded(Step.AUTHORIZE, payment_id=PAY_ID), T0)
    return state


def at_commit() -> SagaState:
    state, _ = decide(at_await_auth(), cb("authorized"), T0)
    return state


def at_capture() -> SagaState:
    state, _ = decide(at_commit(), StepSucceeded(Step.COMMIT), T0)
    return state


def at_await_capture() -> SagaState:
    state, _ = decide(at_capture(), StepSucceeded(Step.CAPTURE), T0)
    return state


def at_confirm() -> SagaState:
    state, _ = decide(at_await_capture(), cb("captured"), T0)
    return state


def drive_chain(
    state: SagaState, cmds: list[Command], now: datetime = T0
) -> tuple[SagaState, list[Step]]:
    """Feed StepSucceeded for each emitted command until the saga stops emitting."""
    seen: list[Step] = []
    while cmds:
        assert len(cmds) == 1, cmds
        seen.append(cmds[0].step)
        state, cmds = decide(state, StepSucceeded(cmds[0].step), now)
    return state, seen


# ---------------------------------------------------------------- start + forward path


def test_start_emits_reserve() -> None:
    state, cmds = start_saga(ORDER_ID, AMOUNT, T0)
    assert state.status is SagaStatus.RUNNING
    assert state.step is Step.RESERVE
    assert state.attempts == 1
    assert state.amount_cents == AMOUNT
    assert steps(cmds) == [Step.RESERVE]
    assert cmds[0].not_before is None


def test_happy_path_forward() -> None:
    state, cmds = start_saga(ORDER_ID, AMOUNT, T0)
    assert steps(cmds) == [Step.RESERVE]

    t1 = T0 + timedelta(seconds=1)
    state, cmds = decide(state, StepSucceeded(Step.RESERVE, reservation_id=RES_ID), t1)
    assert state.step is Step.AUTHORIZE
    assert state.reservation_id == RES_ID
    assert state.deadline == t1 + timedelta(seconds=30)
    assert steps(cmds) == [Step.AUTHORIZE]
    assert cmds[0].payload == {"order_id": str(ORDER_ID), "amount_cents": AMOUNT}

    t2 = t1 + timedelta(seconds=1)
    state, cmds = decide(state, StepSucceeded(Step.AUTHORIZE, payment_id=PAY_ID), t2)
    assert state.step is Step.AWAIT_AUTH
    assert state.payment_id == PAY_ID
    assert state.deadline == t1 + timedelta(seconds=30)  # kept
    assert cmds == []

    state, cmds = decide(state, cb("authorized"), t2)
    assert state.step is Step.COMMIT
    assert steps(cmds) == [Step.COMMIT]
    assert cmds[0].payload == {"reservation_id": str(RES_ID)}

    t3 = t2 + timedelta(seconds=1)
    state, cmds = decide(state, StepSucceeded(Step.COMMIT), t3)
    assert state.step is Step.CAPTURE
    assert state.deadline == t3 + timedelta(seconds=30)
    assert steps(cmds) == [Step.CAPTURE]
    assert cmds[0].payload == {"payment_id": str(PAY_ID), "amount_cents": AMOUNT}

    state, cmds = decide(state, StepSucceeded(Step.CAPTURE), t3)
    assert state.step is Step.AWAIT_CAPTURE
    assert cmds == []

    state, cmds = decide(state, cb("captured"), t3)
    assert state.step is Step.CONFIRM
    assert state.captured is True
    assert steps(cmds) == [Step.CONFIRM]
    assert cmds[0].payload == {"order_id": str(ORDER_ID)}

    state, cmds = decide(state, StepSucceeded(Step.CONFIRM), t3)
    assert state.status is SagaStatus.COMPLETED
    assert state.step is Step.DONE
    assert state.failure_reason is None
    assert cmds == []


def test_authorize_callback_before_202_is_accepted_and_late_202_is_noop() -> None:
    state, cmds = decide(at_authorize(), cb("authorized"), T0)
    assert state.step is Step.COMMIT
    assert state.payment_id == PAY_ID
    assert steps(cmds) == [Step.COMMIT]
    again, cmds = decide(state, StepSucceeded(Step.AUTHORIZE, payment_id=PAY_ID), T0)
    assert again is state
    assert cmds == []


def test_capture_callback_before_202_is_accepted() -> None:
    state, cmds = decide(at_capture(), cb("captured"), T0)
    assert state.step is Step.CONFIRM
    assert steps(cmds) == [Step.CONFIRM]


# ---------------------------------------------------------------- compensation table

VOID_RELEASE_CANCEL = [Step.VOID, Step.RELEASE, Step.CANCEL]
VOID_RETURN_CANCEL = [Step.VOID, Step.RETURN_STOCK, Step.CANCEL]
LATER = T0 + timedelta(seconds=31)

COMPENSATION_CASES: list[tuple[str, object, SagaInput, datetime, str, list[Step]]] = [
    # (id, state factory, input, now, failure_reason, full undo chain)
    (
        "reserve-409",
        at_reserve,
        StepFailed(Step.RESERVE, retryable=False),
        T0,
        "insufficient_stock",
        [Step.CANCEL],
    ),
    (
        "authorize-declined",
        at_authorize,
        StepFailed(Step.AUTHORIZE, retryable=False),
        T0,
        "payment_declined",
        VOID_RELEASE_CANCEL,
    ),
    (
        "authorize-retryable-after-deadline",
        at_authorize,
        StepFailed(Step.AUTHORIZE, retryable=True),
        LATER,
        "payment_timeout",
        VOID_RELEASE_CANCEL,
    ),
    (
        "authorize-deadline",
        at_authorize,
        DeadlineExpired(),
        LATER,
        "payment_timeout",
        VOID_RELEASE_CANCEL,
    ),
    (
        "await-auth-failed-callback",
        at_await_auth,
        cb("failed"),
        T0,
        "payment_declined",
        VOID_RELEASE_CANCEL,
    ),
    (
        "await-auth-deadline",
        at_await_auth,
        DeadlineExpired(),
        LATER,
        "payment_timeout",
        VOID_RELEASE_CANCEL,
    ),
    (
        "await-auth-reservation-expired",
        at_await_auth,
        ReservationExpired(reservation_id=RES_ID),
        T0,
        "reservation_expired",
        VOID_RELEASE_CANCEL,
    ),
    (
        "commit-409",
        at_commit,
        StepFailed(Step.COMMIT, retryable=False),
        T0,
        "reservation_expired",
        VOID_RELEASE_CANCEL,
    ),
    (
        "commit-reservation-expired",
        at_commit,
        ReservationExpired(reservation_id=RES_ID),
        T0,
        "reservation_expired",
        VOID_RELEASE_CANCEL,
    ),
    (
        "capture-422",
        at_capture,
        StepFailed(Step.CAPTURE, retryable=False),
        T0,
        "capture_failed",
        VOID_RETURN_CANCEL,
    ),
    (
        "capture-deadline",
        at_capture,
        DeadlineExpired(),
        LATER,
        "payment_timeout",
        VOID_RETURN_CANCEL,
    ),
    (
        "await-capture-failed-callback",
        at_await_capture,
        cb("failed"),
        T0,
        "capture_failed",
        VOID_RETURN_CANCEL,
    ),
    (
        "await-capture-deadline",
        at_await_capture,
        DeadlineExpired(),
        LATER,
        "payment_timeout",
        VOID_RETURN_CANCEL,
    ),
]


@pytest.mark.parametrize(
    ("factory", "inp", "now", "reason", "chain"),
    [c[1:] for c in COMPENSATION_CASES],
    ids=[c[0] for c in COMPENSATION_CASES],
)
def test_compensation_table(
    factory: object, inp: SagaInput, now: datetime, reason: str, chain: list[Step]
) -> None:
    assert callable(factory)
    state, cmds = decide(factory(), inp, now)
    assert state.status is SagaStatus.COMPENSATING
    assert state.failure_reason == reason
    assert state.step is chain[0]
    assert state.attempts == 1
    assert state.deadline is None
    final, ran = drive_chain(state, cmds, now)
    assert ran == chain
    assert final.status is SagaStatus.CANCELLED
    assert final.step is Step.DONE
    assert final.failure_reason == reason


def test_cancel_payload_carries_reason() -> None:
    state, cmds = decide(at_reserve(), StepFailed(Step.RESERVE, retryable=False), T0)
    assert cmds[0].payload == {"order_id": str(ORDER_ID), "reason": "insufficient_stock"}


def test_step_failed_reason_override() -> None:
    state, _ = decide(at_reserve(), StepFailed(Step.RESERVE, retryable=False, reason="x"), T0)
    assert state.failure_reason == "x"


def test_compensation_payloads() -> None:
    state, cmds = decide(at_commit(), StepFailed(Step.COMMIT, retryable=False), T0)
    assert cmds[0].payload == {"order_id": str(ORDER_ID)}  # void-by-order
    state, cmds = decide(state, StepSucceeded(Step.VOID), T0)
    assert cmds[0].payload == {"reservation_id": str(RES_ID)}
    state, _ = decide(at_capture(), StepFailed(Step.CAPTURE, retryable=False), T0)
    state, cmds = decide(state, StepSucceeded(Step.VOID), T0)
    assert cmds[0].step is Step.RETURN_STOCK
    assert cmds[0].payload == {"reservation_id": str(RES_ID)}


def test_release_skipped_when_no_reservation() -> None:
    # A reservation id was never reported (defensive): RELEASE is dropped, VOID still runs.
    state = dataclasses.replace(at_authorize(), reservation_id=None)
    state, cmds = decide(state, StepFailed(Step.AUTHORIZE, retryable=False), T0)
    _, ran = drive_chain(state, cmds)
    assert ran == [Step.VOID, Step.CANCEL]


def test_confirm_failure_after_capture_refunds() -> None:
    state = at_confirm()
    for _ in range(MAX_FORWARD_ATTEMPTS - 1):
        state, cmds = decide(state, StepFailed(Step.CONFIRM, retryable=True), T0)
        assert steps(cmds) == [Step.CONFIRM]
    state, cmds = decide(state, StepFailed(Step.CONFIRM, retryable=True), T0)
    assert state.failure_reason == "internal_error"
    _, ran = drive_chain(state, cmds)
    assert ran == [Step.REFUND, Step.RETURN_STOCK, Step.CANCEL]


# ---------------------------------------------------------------- retries + backoff


def test_backoff_values() -> None:
    assert [backoff(n) for n in (1, 2, 3, 4, 5)] == [
        timedelta(seconds=0.5),
        timedelta(seconds=1),
        timedelta(seconds=2),
        timedelta(seconds=4),
        timedelta(seconds=8),
    ]
    assert backoff(8) == timedelta(seconds=60)
    assert backoff(100) == timedelta(seconds=60)


@pytest.mark.parametrize(
    ("factory", "step"),
    [(at_reserve, Step.RESERVE), (at_authorize, Step.AUTHORIZE), (at_commit, Step.COMMIT)],
)
def test_forward_retry_exhausts_at_five_attempts(factory: object, step: Step) -> None:
    assert callable(factory)
    state: SagaState = factory()
    now = T0
    expected_delays = [0.5, 1, 2, 4]
    for attempt, delay in enumerate(expected_delays, start=1):
        assert state.attempts == attempt
        state, cmds = decide(state, StepFailed(step, retryable=True), now)
        assert state.status is SagaStatus.RUNNING
        assert state.step is step
        assert steps(cmds) == [step]
        assert cmds[0].not_before == now + timedelta(seconds=delay)
        assert cmds[0].idempotency_key == f"{ORDER_ID}:{step.value}"
    assert state.attempts == MAX_FORWARD_ATTEMPTS == 5
    state, cmds = decide(state, StepFailed(step, retryable=True), now)
    assert state.status is SagaStatus.COMPENSATING
    assert state.failure_reason == "internal_error"
    assert cmds[0].not_before is None


def test_forward_retry_stops_at_deadline() -> None:
    state = at_authorize()
    state, cmds = decide(
        state, StepFailed(Step.AUTHORIZE, retryable=True), T0 + timedelta(seconds=29)
    )
    assert steps(cmds) == [Step.AUTHORIZE]
    assert state.status is SagaStatus.RUNNING
    state, cmds = decide(state, StepFailed(Step.AUTHORIZE, retryable=True), T0 + STEP_TIMEOUT)
    assert state.status is SagaStatus.COMPENSATING
    assert state.failure_reason == "payment_timeout"
    assert steps(cmds) == [Step.VOID]


def test_compensation_retry_never_gives_up_and_caps_backoff() -> None:
    state, _ = decide(at_commit(), StepFailed(Step.COMMIT, retryable=False), T0)
    assert state.step is Step.VOID
    for attempt in range(1, 21):
        state, cmds = decide(state, StepFailed(Step.VOID, retryable=True), T0)
        assert state.status is SagaStatus.COMPENSATING
        assert steps(cmds) == [Step.VOID]
        assert cmds[0].not_before == T0 + min(
            timedelta(seconds=0.5 * 2 ** (attempt - 1)), timedelta(seconds=60)
        )
    assert state.attempts == 21
    assert cmds[0].not_before == T0 + timedelta(seconds=60)
    final, ran = drive_chain(state, [cmds[0]])
    assert ran == VOID_RELEASE_CANCEL
    assert final.status is SagaStatus.CANCELLED


def test_void_409_switches_to_refund() -> None:
    state, _ = decide(at_await_capture(), DeadlineExpired(), LATER)
    assert state.step is Step.VOID
    state, cmds = decide(state, StepFailed(Step.VOID, retryable=False), LATER)
    assert state.step is Step.REFUND
    assert state.captured is True
    assert cmds[0].payload == {
        "order_id": str(ORDER_ID),
        "payment_id": str(PAY_ID),
        "amount_cents": AMOUNT,
    }
    assert cmds[0].idempotency_key == f"{ORDER_ID}:refund"
    _, ran = drive_chain(state, cmds, LATER)
    assert ran == [Step.REFUND, Step.RETURN_STOCK, Step.CANCEL]


def test_non_retryable_failure_of_other_compensation_moves_on() -> None:
    state, _ = decide(at_capture(), StepFailed(Step.CAPTURE, retryable=False), T0)
    state, cmds = decide(state, StepSucceeded(Step.VOID), T0)
    assert state.step is Step.RETURN_STOCK
    state, cmds = decide(state, StepFailed(Step.RETURN_STOCK, retryable=False), T0)
    assert steps(cmds) == [Step.CANCEL]


# ---------------------------------------------------------------- late inputs


def cancelled_after_auth_timeout() -> SagaState:
    state, cmds = decide(at_await_auth(), DeadlineExpired(), LATER)
    final, _ = drive_chain(state, cmds, LATER)
    assert final.status is SagaStatus.CANCELLED
    return final


def test_late_authorized_after_cancel_emits_void() -> None:
    state = cancelled_after_auth_timeout()
    new, cmds = decide(state, cb("authorized"), LATER)
    # re-enters COMPENSATING with only VOID so the normal retry applies
    assert new.status is SagaStatus.COMPENSATING
    assert new.step is Step.VOID
    assert new.compensations == ()
    assert new.attempts == 1
    assert new.failure_reason == state.failure_reason
    assert steps(cmds) == [Step.VOID]
    assert cmds[0].idempotency_key == f"{ORDER_ID}:void"
    assert cmds[0].payload == {"order_id": str(ORDER_ID)}


def test_late_captured_after_cancel_emits_refund() -> None:
    state = cancelled_after_auth_timeout()
    new, cmds = decide(state, cb("captured"), LATER)
    assert new.status is SagaStatus.COMPENSATING
    assert new.step is Step.REFUND
    assert new.compensations == ()
    assert new.captured is True
    assert steps(cmds) == [Step.REFUND]
    assert cmds[0].idempotency_key == f"{ORDER_ID}:refund"
    assert cmds[0].payload == {
        "order_id": str(ORDER_ID),
        "payment_id": str(PAY_ID),
        "amount_cents": AMOUNT,
    }


def test_late_refund_after_cancel_retries_and_ends_cancelled_without_cancel() -> None:
    state, cmds = decide(cancelled_after_auth_timeout(), cb("captured", callback_id="cb9"), LATER)
    state, cmds = decide(state, StepFailed(Step.REFUND, retryable=True), LATER)
    assert steps(cmds) == [Step.REFUND]
    assert cmds[0].not_before == LATER + timedelta(seconds=0.5)
    assert cmds[0].idempotency_key == f"{ORDER_ID}:refund"
    state, cmds = decide(state, StepSucceeded(Step.REFUND), LATER)
    assert cmds == []  # no second CANCEL: the order is already cancelled
    assert state.status is SagaStatus.CANCELLED
    assert state.step is Step.DONE


def test_late_void_after_cancel_is_retried_then_ends_cancelled() -> None:
    state, cmds = decide(cancelled_after_auth_timeout(), cb("authorized"), LATER)
    for attempt in (1, 2, 3):
        state, cmds = decide(state, StepFailed(Step.VOID, retryable=True), LATER)
        assert steps(cmds) == [Step.VOID]
        assert cmds[0].not_before == LATER + backoff(attempt)
    final, ran = drive_chain(state, cmds, LATER)
    assert ran == [Step.VOID]
    assert final.status is SagaStatus.CANCELLED
    assert final.step is Step.DONE


def _compensating_at(step: Step) -> SagaState:
    state, cmds = decide(at_await_auth(), DeadlineExpired(), LATER)
    while state.step is not step:
        state, cmds = decide(state, StepSucceeded(state.step), LATER)
    return state


def test_late_captured_while_release_runs_refund_before_cancel() -> None:
    state = _compensating_at(Step.RELEASE)
    state, cmds = decide(state, cb("captured"), LATER)
    assert cmds == []  # queued behind the step in flight
    assert state.step is Step.RELEASE
    assert state.compensations == (Step.REFUND, Step.CANCEL)
    # the in-flight RELEASE failing transiently keeps the queued REFUND
    state, cmds = decide(state, StepFailed(Step.RELEASE, retryable=True), LATER)
    final, ran = drive_chain(state, cmds, LATER)
    assert ran == [Step.RELEASE, Step.REFUND, Step.CANCEL]
    assert final.status is SagaStatus.CANCELLED


def test_late_authorized_while_release_queues_void() -> None:
    state = _compensating_at(Step.RELEASE)
    state, cmds = decide(state, cb("authorized"), LATER)
    assert cmds == []
    final, ran = drive_chain(state, [Command(Step.RELEASE, f"{ORDER_ID}:release")], LATER)
    assert ran == [Step.RELEASE, Step.VOID, Step.CANCEL]
    assert final.status is SagaStatus.CANCELLED


def test_late_authorized_while_void_in_flight_is_covered() -> None:
    state = _compensating_at(Step.VOID)
    new, cmds = decide(state, cb("authorized"), LATER)
    assert cmds == []
    assert new.step is Step.VOID
    assert new.compensations == state.compensations


def test_late_callback_while_refund_queued_or_running_is_covered() -> None:
    state = _compensating_at(Step.RELEASE)
    state, _ = decide(state, cb("captured"), LATER)
    for kind in ("captured", "authorized"):
        new, cmds = decide(state, cb(kind), LATER)
        assert cmds == []
        assert new.compensations == (Step.REFUND, Step.CANCEL)


def test_captured_while_void_in_flight_then_void_409_refunds_once() -> None:
    state = _compensating_at(Step.VOID)
    state, cmds = decide(state, cb("captured"), LATER)
    assert cmds == []
    assert state.compensations == (Step.REFUND, Step.RELEASE, Step.CANCEL)
    state, cmds = decide(state, StepFailed(Step.VOID, retryable=False), LATER)
    assert state.step is Step.REFUND
    assert state.compensations == (Step.RELEASE, Step.CANCEL)
    assert cmds[0].idempotency_key == f"{ORDER_ID}:refund"
    assert cmds[0].payload["amount_cents"] == AMOUNT
    final, ran = drive_chain(state, cmds, LATER)
    assert ran == [Step.REFUND, Step.RELEASE, Step.CANCEL]
    assert final.status is SagaStatus.CANCELLED


def test_captured_while_void_in_flight_then_void_ok_still_refunds() -> None:
    state = _compensating_at(Step.VOID)
    state, _ = decide(state, cb("captured"), LATER)
    final, ran = drive_chain(state, [Command(Step.VOID, f"{ORDER_ID}:void")], LATER)
    assert ran == [Step.VOID, Step.REFUND, Step.RELEASE, Step.CANCEL]
    assert final.status is SagaStatus.CANCELLED


def test_ambiguous_commit_release_409_switches_to_return_stock() -> None:
    state = at_commit()
    for _ in range(MAX_FORWARD_ATTEMPTS):
        state, cmds = decide(state, StepFailed(Step.COMMIT, retryable=True), T0)
    assert state.status is SagaStatus.COMPENSATING
    assert state.failure_reason == "internal_error"
    assert steps(cmds) == [Step.VOID]
    state, cmds = decide(state, StepSucceeded(Step.VOID), T0)
    assert steps(cmds) == [Step.RELEASE]
    state, cmds = decide(state, StepFailed(Step.RELEASE, retryable=False), T0)
    assert state.step is Step.RETURN_STOCK
    assert state.attempts == 1
    assert state.compensations == (Step.CANCEL,)
    assert steps(cmds) == [Step.RETURN_STOCK]
    assert cmds[0].idempotency_key == f"{ORDER_ID}:return_stock"
    assert cmds[0].payload == {"reservation_id": str(RES_ID)}
    final, ran = drive_chain(state, cmds)
    assert ran == [Step.RETURN_STOCK, Step.CANCEL]
    assert final.status is SagaStatus.CANCELLED


@pytest.mark.parametrize("kind", ["failed", "voided"])
def test_late_failed_or_voided_after_cancel_is_noop(kind: str) -> None:
    state = cancelled_after_auth_timeout()
    new, cmds = decide(state, cb(kind), LATER)
    assert cmds == []
    assert new.status is SagaStatus.CANCELLED


def test_voided_callback_while_running_is_noop() -> None:
    state = at_await_auth()
    new, cmds = decide(state, cb("voided"), T0)
    assert cmds == []
    assert new.step is Step.AWAIT_AUTH


@pytest.mark.parametrize("kind", ["authorized", "captured", "failed", "voided"])
def test_callbacks_after_completed_are_noop(kind: str) -> None:
    state, _ = decide(at_confirm(), StepSucceeded(Step.CONFIRM), T0)
    new, cmds = decide(state, cb(kind), T0)
    assert cmds == []
    assert new.status is SagaStatus.COMPLETED


def test_duplicate_callback_is_noop() -> None:
    state = at_await_auth()
    first = cb("authorized", callback_id="dup-1")
    state, cmds = decide(state, first, T0)
    assert steps(cmds) == [Step.COMMIT]
    again, cmds = decide(state, first, T0)
    assert again is state
    assert cmds == []
    # also after cancel: a replayed late callback must not re-emit
    cancelled = cancelled_after_auth_timeout()
    late = cb("captured", callback_id="dup-2")
    cancelled, cmds = decide(cancelled, late, LATER)
    assert steps(cmds) == [Step.REFUND]
    again, cmds = decide(cancelled, late, LATER)
    assert again is cancelled
    assert cmds == []


def test_compensation_commands_are_idempotent_keys() -> None:
    state, cmds = decide(at_await_capture(), DeadlineExpired(), LATER)
    all_cmds = list(cmds)
    state, cmds = decide(state, StepFailed(Step.VOID, retryable=False), LATER)  # -> REFUND
    all_cmds += cmds
    while cmds:
        state, cmds = decide(state, StepSucceeded(cmds[0].step), LATER)
        all_cmds += cmds
    assert steps(all_cmds) == [Step.VOID, Step.REFUND, Step.RETURN_STOCK, Step.CANCEL]
    for c in all_cmds:
        assert c.idempotency_key == f"{ORDER_ID}:{c.step}"
        assert c.idempotency_key == f"{ORDER_ID}:{c.step.value}"


def test_forward_command_keys() -> None:
    _, cmds = start_saga(ORDER_ID, AMOUNT, T0)
    assert cmds[0].idempotency_key == f"{ORDER_ID}:reserve"


def test_reservation_expired_after_commit_ignored() -> None:
    for state in (at_capture(), at_await_capture(), at_confirm()):
        new, cmds = decide(state, ReservationExpired(reservation_id=RES_ID), T0)
        assert new is state
        assert cmds == []


def test_reservation_expired_for_other_reservation_ignored() -> None:
    state = at_commit()
    new, cmds = decide(state, ReservationExpired(reservation_id=uuid4()), T0)
    assert new is state
    assert cmds == []


def test_reservation_expired_when_compensating_ignored() -> None:
    state, _ = decide(at_await_auth(), DeadlineExpired(), LATER)
    new, cmds = decide(state, ReservationExpired(reservation_id=RES_ID), LATER)
    assert new is state
    assert cmds == []


STALE_CASES: list[tuple[str, object, SagaInput, datetime]] = [
    ("succeeded-wrong-step", at_await_auth, StepSucceeded(Step.RESERVE, reservation_id=RES_ID), T0),
    ("failed-wrong-step", at_commit, StepFailed(Step.AUTHORIZE, retryable=False), T0),
    ("deadline-not-reached", at_await_auth, DeadlineExpired(), T0 + timedelta(seconds=29)),
    ("deadline-on-reserve", at_reserve, DeadlineExpired(), LATER),
    ("deadline-on-commit", at_commit, DeadlineExpired(), LATER),
    ("captured-cb-in-await-auth", at_await_auth, cb("captured"), T0),
    ("authorized-cb-in-capture", at_capture, cb("authorized"), T0),
    ("reservation-expired-at-reserve", at_reserve, ReservationExpired(reservation_id=RES_ID), T0),
]


@pytest.mark.parametrize(
    ("factory", "inp", "now"), [c[1:] for c in STALE_CASES], ids=[c[0] for c in STALE_CASES]
)
def test_stale_or_wrong_step_inputs_are_noop(
    factory: object, inp: SagaInput, now: datetime
) -> None:
    assert callable(factory)
    state: SagaState = factory()
    new, cmds = decide(state, inp, now)
    assert cmds == []
    assert dataclasses.replace(new, seen_callbacks=state.seen_callbacks) == state


def test_stale_step_result_while_compensating_is_noop() -> None:
    state, _ = decide(at_await_auth(), DeadlineExpired(), LATER)
    for inp in (
        StepSucceeded(Step.AUTHORIZE, payment_id=PAY_ID),
        StepSucceeded(Step.RELEASE),  # not yet in flight
        DeadlineExpired(),
    ):
        new, cmds = decide(state, inp, LATER + timedelta(minutes=5))
        assert new is state
        assert cmds == []


def test_completed_and_cancelled_ignore_step_results() -> None:
    cancelled = cancelled_after_auth_timeout()
    for inp in (StepSucceeded(Step.CANCEL), StepFailed(Step.CANCEL, retryable=True)):
        new, cmds = decide(cancelled, inp, LATER)
        assert new is cancelled
        assert cmds == []


# ---------------------------------------------------------------- purity


def test_decide_is_pure_and_state_frozen() -> None:
    state = at_await_auth()
    snapshot = dataclasses.replace(state)
    new, _ = decide(state, cb("authorized"), T0)
    assert state == snapshot
    assert new is not state
    with pytest.raises(dataclasses.FrozenInstanceError):
        state.step = Step.DONE  # type: ignore[misc]
    cmd = Command(step=Step.CANCEL, idempotency_key="k", payload={}, not_before=None)
    with pytest.raises(dataclasses.FrozenInstanceError):
        cmd.step = Step.VOID  # type: ignore[misc]


def test_decide_is_deterministic() -> None:
    a = decide(at_authorize(), StepFailed(Step.AUTHORIZE, retryable=True), T0)
    b = decide(at_authorize(), StepFailed(Step.AUTHORIZE, retryable=True), T0)
    assert a == b


@pytest.mark.parametrize(
    "bad_now",
    [
        datetime(2026, 12, 14, 12, 0),
        datetime(2026, 12, 14, 12, 0, tzinfo=timezone(timedelta(hours=2))),
    ],
)
def test_now_must_be_utc_aware(bad_now: datetime) -> None:
    with pytest.raises(ValueError):
        decide(at_reserve(), StepSucceeded(Step.RESERVE, reservation_id=RES_ID), bad_now)
    with pytest.raises(ValueError):
        start_saga(ORDER_ID, AMOUNT, bad_now)
