"""Order saga: a pure state machine.

``decide(state, input, now)`` returns the next state and the commands to run. It never does
I/O and never reads the clock: the runner passes ``now`` (timezone-aware UTC), executes the
emitted command and feeds the outcome back as ``StepSucceeded``/``StepFailed`` for
``state.step``. Exactly one step is in flight at a time.

Late payment success after the saga gave up (``authorized``/``captured`` callback while
COMPENSATING or CANCELLED) is folded into the undo chain: while COMPENSATING, VOID/REFUND is
queued right after the current step (unless already covered); a CANCELLED saga re-enters
COMPENSATING with just VOID/REFUND and returns to CANCELLED/DONE without re-emitting CANCEL.
So late compensations get the same never-give-up retry as any other compensation.

Forward path::

    RESERVE -> AUTHORIZE -> AWAIT_AUTH -> COMMIT -> CAPTURE -> AWAIT_CAPTURE -> CONFIRM -> DONE

On failure the failed step picks an undo chain, run in order (VOID always means void-by-order,
so it is safe even when the payment id is unknown or the authorization arrives late).
"""

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from enum import StrEnum, auto
from uuid import UUID

STEP_TIMEOUT = timedelta(seconds=30)
MAX_FORWARD_ATTEMPTS = 5
BACKOFF_BASE = timedelta(seconds=0.5)
BACKOFF_CAP = timedelta(seconds=60)


class Step(StrEnum):
    RESERVE = auto()
    AUTHORIZE = auto()
    AWAIT_AUTH = auto()
    COMMIT = auto()
    CAPTURE = auto()
    AWAIT_CAPTURE = auto()
    CONFIRM = auto()
    VOID = auto()
    REFUND = auto()
    RELEASE = auto()
    RETURN_STOCK = auto()
    CANCEL = auto()
    DONE = auto()


class SagaStatus(StrEnum):
    RUNNING = auto()
    COMPENSATING = auto()
    COMPLETED = auto()
    CANCELLED = auto()


class FailureReason(StrEnum):
    INSUFFICIENT_STOCK = auto()
    PAYMENT_DECLINED = auto()
    PAYMENT_TIMEOUT = auto()
    RESERVATION_EXPIRED = auto()
    CAPTURE_FAILED = auto()
    INTERNAL_ERROR = auto()


@dataclass(frozen=True)
class SagaState:
    order_id: UUID
    status: SagaStatus
    step: Step
    reservation_id: UUID | None = None
    payment_id: UUID | None = None
    deadline: datetime | None = None
    failure_reason: str | None = None
    attempts: int = 0
    amount_cents: int = 0
    compensations: tuple[Step, ...] = ()  # remaining undo chain after ``step``
    seen_callbacks: frozenset[str] = frozenset()
    captured: bool = False


@dataclass(frozen=True)
class Command:
    step: Step
    idempotency_key: str
    payload: Mapping[str, str | int] = field(default_factory=dict)
    not_before: datetime | None = None


# ---------------------------------------------------------------- inputs


@dataclass(frozen=True)
class StepSucceeded:
    step: Step
    reservation_id: UUID | None = None  # from RESERVE
    payment_id: UUID | None = None  # from AUTHORIZE (202 body)


@dataclass(frozen=True)
class StepFailed:
    step: Step
    retryable: bool
    reason: str | None = None  # overrides the step's default failure_reason


@dataclass(frozen=True)
class PaymentCallback:
    kind: str  # authorized | captured | failed | voided
    callback_id: str
    payment_id: UUID | None = None
    amount_cents: int = 0


@dataclass(frozen=True)
class DeadlineExpired:
    pass


@dataclass(frozen=True)
class ReservationExpired:
    reservation_id: UUID | None = None


type SagaInput = StepSucceeded | StepFailed | PaymentCallback | DeadlineExpired | ReservationExpired
type Decision = tuple[SagaState, list[Command]]

_PAYMENT_STEPS = frozenset({Step.AUTHORIZE, Step.AWAIT_AUTH, Step.CAPTURE, Step.AWAIT_CAPTURE})
_AUTH_STEPS = frozenset({Step.AUTHORIZE, Step.AWAIT_AUTH})
_CAPTURE_STEPS = frozenset({Step.CAPTURE, Step.AWAIT_CAPTURE})
_PRE_COMMIT_STEPS = frozenset({Step.AUTHORIZE, Step.AWAIT_AUTH, Step.COMMIT})

# Default failure_reason for a non-retryable failure of each forward step.
_DECLINE_REASON: dict[Step, FailureReason] = {
    Step.RESERVE: FailureReason.INSUFFICIENT_STOCK,
    Step.AUTHORIZE: FailureReason.PAYMENT_DECLINED,
    Step.COMMIT: FailureReason.RESERVATION_EXPIRED,
    Step.CAPTURE: FailureReason.CAPTURE_FAILED,
    Step.CONFIRM: FailureReason.INTERNAL_ERROR,
}


def backoff(attempts: int) -> timedelta:
    """Delay before re-running a step that has failed ``attempts`` times (>= 1)."""
    exp = min(attempts - 1, 16)  # 0.5 s * 2**16 is far past the cap; avoids huge numbers
    return min(BACKOFF_BASE * (1 << exp), BACKOFF_CAP)


def _check_now(now: datetime) -> None:
    if now.tzinfo is None or now.utcoffset() != timedelta(0):
        raise ValueError("now must be a timezone-aware UTC datetime")


def _command(state: SagaState, step: Step, not_before: datetime | None = None) -> Command:
    oid = str(state.order_id)
    payload: dict[str, str | int]
    match step:
        case Step.RESERVE | Step.CONFIRM | Step.VOID:
            payload = {"order_id": oid}
        case Step.AUTHORIZE:
            payload = {"order_id": oid, "amount_cents": state.amount_cents}
        case Step.COMMIT | Step.RELEASE | Step.RETURN_STOCK:
            payload = {"reservation_id": str(state.reservation_id)}
        case Step.CAPTURE:
            payload = {"payment_id": str(state.payment_id), "amount_cents": state.amount_cents}
        case Step.REFUND:
            # payment_id may be unknown (VOID 409 before any callback): the runner then looks
            # the payment up by order id.
            payload = {"order_id": oid}
            if state.payment_id is not None:
                payload["payment_id"] = str(state.payment_id)
            payload["amount_cents"] = state.amount_cents
        case Step.CANCEL:
            payload = {"order_id": oid, "reason": state.failure_reason or ""}
        case _:  # pragma: no cover - AWAIT_* and DONE are never commands
            raise ValueError(f"step {step} has no command")
    return Command(
        step=step,
        idempotency_key=f"{state.order_id}:{step.value}",
        payload=payload,
        not_before=not_before,
    )


_NO_COMMAND_STEPS = frozenset({Step.AWAIT_AUTH, Step.AWAIT_CAPTURE, Step.DONE})
LOCAL_STEPS = frozenset({Step.CONFIRM, Step.CANCEL})


def command_for(state: SagaState) -> Command | None:
    """The command for the step currently in flight (None while awaiting or when done).

    The runner re-derives the command from the persisted state instead of trusting the
    commands returned earlier by ``decide``; the key is the same, so a re-run after a crash is
    an idempotent replay. ``not_before`` is not reconstructed (the runner stores it as
    ``next_run_at``).
    """
    if state.step in _NO_COMMAND_STEPS or state.status in (
        SagaStatus.COMPLETED,
        SagaStatus.CANCELLED,
    ):
        return None
    return _command(state, state.step)


def start_saga(order_id: UUID, amount_cents: int, now: datetime) -> Decision:
    _check_now(now)
    state = SagaState(
        order_id=order_id,
        status=SagaStatus.RUNNING,
        step=Step.RESERVE,
        attempts=1,
        amount_cents=amount_cents,
    )
    return state, [_command(state, Step.RESERVE)]


# ---------------------------------------------------------------- transitions


def _enter(state: SagaState, step: Step, deadline: datetime | None = None) -> Decision:
    """Move to a forward step that emits a command (attempt 1)."""
    new = replace(state, step=step, attempts=1, deadline=deadline)
    return new, [_command(new, step)]


def _undo_chain(state: SagaState, failed_at: Step) -> list[Step]:
    if failed_at is Step.RESERVE:
        return [Step.CANCEL]
    payment_undo = Step.REFUND if state.captured else Step.VOID
    stock_undo = Step.RELEASE if failed_at in _PRE_COMMIT_STEPS else Step.RETURN_STOCK
    chain = [payment_undo]
    if state.reservation_id is not None:
        chain.append(stock_undo)
    chain.append(Step.CANCEL)
    return chain


def _compensate(state: SagaState, failed_at: Step, reason: str) -> Decision:
    first, *rest = _undo_chain(state, failed_at)
    new = replace(
        state,
        status=SagaStatus.COMPENSATING,
        step=first,
        compensations=tuple(rest),
        attempts=1,
        deadline=None,
        failure_reason=str(reason),
    )
    return new, [_command(new, first)]


def _next_compensation(state: SagaState) -> Decision:
    if not state.compensations:
        return replace(state, status=SagaStatus.CANCELLED, step=Step.DONE, attempts=0), []
    first, *rest = state.compensations
    new = replace(state, step=first, compensations=tuple(rest), attempts=1)
    return new, [_command(new, first)]


def _retry(state: SagaState, now: datetime) -> Decision:
    new = replace(state, attempts=state.attempts + 1)
    return new, [_command(new, state.step, not_before=now + backoff(state.attempts))]


def _forward_succeeded(state: SagaState, inp: StepSucceeded, now: datetime) -> Decision:
    match state.step:
        case Step.RESERVE:
            state = replace(state, reservation_id=inp.reservation_id or state.reservation_id)
            return _enter(state, Step.AUTHORIZE, deadline=now + STEP_TIMEOUT)
        case Step.AUTHORIZE:
            new = replace(
                state,
                step=Step.AWAIT_AUTH,
                attempts=0,
                payment_id=inp.payment_id or state.payment_id,
            )
            return new, []
        case Step.COMMIT:
            return _enter(state, Step.CAPTURE, deadline=now + STEP_TIMEOUT)
        case Step.CAPTURE:
            return replace(state, step=Step.AWAIT_CAPTURE, attempts=0), []
        case Step.CONFIRM:
            new = replace(state, status=SagaStatus.COMPLETED, step=Step.DONE, attempts=0)
            return new, []
        case _:  # pragma: no cover - AWAIT_* never have a command in flight
            return state, []


def _forward_failed(state: SagaState, inp: StepFailed, now: datetime) -> Decision:
    past_deadline = state.deadline is not None and now >= state.deadline
    if inp.retryable and state.attempts < MAX_FORWARD_ATTEMPTS and not past_deadline:
        return _retry(state, now)
    if inp.reason is not None:
        reason = inp.reason
    elif inp.retryable:
        reason = FailureReason.PAYMENT_TIMEOUT if past_deadline else FailureReason.INTERNAL_ERROR
    else:
        reason = _DECLINE_REASON[state.step]
    return _compensate(state, state.step, reason)


def _compensation_failed(state: SagaState, inp: StepFailed, now: datetime) -> Decision:
    if inp.retryable:
        return _retry(state, now)  # compensations never give up
    if state.step is Step.VOID:
        # 409: the payment is already captured, so it has to be refunded instead. A REFUND
        # already queued by a captured callback is dropped: this one replaces it.
        rest = tuple(s for s in state.compensations if s is not Step.REFUND)
        new = replace(state, step=Step.REFUND, compensations=rest, captured=True, attempts=1)
        return new, [_command(new, Step.REFUND)]
    if state.step is Step.RELEASE:
        # 409: the reservation is already committed (e.g. an ambiguous COMMIT that actually
        # succeeded), so the stock has to be returned instead.
        new = replace(state, step=Step.RETURN_STOCK, attempts=1)
        return new, [_command(new, Step.RETURN_STOCK)]
    # Any other permanent refusal (already returned/refunded): nothing left to undo.
    return _next_compensation(state)


def _late_compensation(state: SagaState, undo: Step) -> Decision:
    """Fold a late VOID/REFUND into the undo chain of a COMPENSATING or CANCELLED saga."""
    if state.status is SagaStatus.CANCELLED:
        new = replace(
            state, status=SagaStatus.COMPENSATING, step=undo, compensations=(), attempts=1
        )
        return new, [_command(new, undo)]
    covering = {Step.VOID, Step.REFUND} if undo is Step.VOID else {Step.REFUND}
    if state.step in covering or covering & set(state.compensations):
        return state, []
    # Queue right after the step in flight; a pending VOID is superseded by REFUND.
    rest = tuple(s for s in state.compensations if s is not Step.VOID or undo is Step.VOID)
    return replace(state, compensations=(undo, *rest)), []


def _on_callback(state: SagaState, inp: PaymentCallback) -> Decision:
    if inp.callback_id in state.seen_callbacks:
        return state, []
    state = replace(
        state,
        seen_callbacks=state.seen_callbacks | {inp.callback_id},
        payment_id=state.payment_id or inp.payment_id,
    )
    if state.status in (SagaStatus.COMPENSATING, SagaStatus.CANCELLED):
        # Late success after giving up: undo it through the compensation chain.
        if inp.kind == "authorized":
            return _late_compensation(state, Step.VOID)
        if inp.kind == "captured":
            return _late_compensation(replace(state, captured=True), Step.REFUND)
        return state, []
    if state.status is not SagaStatus.RUNNING:
        return state, []
    if state.step in _AUTH_STEPS:
        if inp.kind == "authorized":
            return _enter(state, Step.COMMIT)
        if inp.kind == "failed":
            return _compensate(state, state.step, FailureReason.PAYMENT_DECLINED)
    elif state.step in _CAPTURE_STEPS:
        if inp.kind == "captured":
            return _enter(replace(state, captured=True), Step.CONFIRM)
        if inp.kind == "failed":
            return _compensate(state, state.step, FailureReason.CAPTURE_FAILED)
    return state, []


def decide(state: SagaState, inp: SagaInput, now: datetime) -> Decision:
    """Pure transition function: returns the new state and the commands to execute."""
    _check_now(now)
    match inp:
        case PaymentCallback():
            return _on_callback(state, inp)
        case StepSucceeded() if inp.step is state.step:
            if state.status is SagaStatus.RUNNING:
                return _forward_succeeded(state, inp, now)
            if state.status is SagaStatus.COMPENSATING:
                return _next_compensation(state)
        case StepFailed() if inp.step is state.step:
            if state.status is SagaStatus.RUNNING:
                return _forward_failed(state, inp, now)
            if state.status is SagaStatus.COMPENSATING:
                return _compensation_failed(state, inp, now)
        case DeadlineExpired():
            if (
                state.status is SagaStatus.RUNNING
                and state.step in _PAYMENT_STEPS
                and state.deadline is not None
                and now >= state.deadline
            ):
                return _compensate(state, state.step, FailureReason.PAYMENT_TIMEOUT)
        case ReservationExpired():
            matches = inp.reservation_id is None or inp.reservation_id == state.reservation_id
            if (
                state.status is SagaStatus.RUNNING
                and state.step in _PRE_COMMIT_STEPS
                and state.reservation_id is not None
                and matches
            ):
                return _compensate(state, state.step, FailureReason.RESERVATION_EXPIRED)
    return state, []
