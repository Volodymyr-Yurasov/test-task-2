"""Saga persistence: (de)serialising the state and applying ``decide`` inside a transaction.

Every path that changes a saga (runner, payment callback, reservation-expired consumer) locks
the ``sagas`` row FOR UPDATE, feeds one input to ``decide`` and calls :func:`advance`, which in
the caller's transaction writes the new state, a ``saga_steps`` row, the order status and any
outbox events. CONFIRM/CANCEL are local steps: they run right here, in the same transaction.
HTTP is never executed here (only the runner does that, outside any transaction).
"""

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID

import structlog
from shopflow_common.events.orders import OrderCancelledV1, OrderConfirmedV1
from shopflow_common.metrics import SAGA_COMPENSATION_SKIPPED, SAGA_TOTAL
from shopflow_common.outbox import add_event
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from orders.db.models import OrderRow, SagaRow, SagaStepRow
from orders.domain.saga import (
    LOCAL_STEPS,
    DeadlineExpired,
    PaymentCallback,
    ReservationExpired,
    SagaInput,
    SagaState,
    SagaStatus,
    Step,
    StepFailed,
    StepSucceeded,
    command_for,
    decide,
)

log = structlog.get_logger("orders.saga")

PRODUCER = "orders"
TERMINAL = frozenset({SagaStatus.COMPLETED, SagaStatus.CANCELLED})
# A non-retryable failure of these compensation steps advances the chain: the undo is SKIPPED.
# (VOID -> REFUND and RELEASE -> RETURN_STOCK are replacements, not skips.)
SKIPPABLE = frozenset({Step.REFUND, Step.RETURN_STOCK, Step.CANCEL})
PAYMENT_STEPS = frozenset({Step.AUTHORIZE, Step.AWAIT_AUTH, Step.CAPTURE, Step.AWAIT_CAPTURE})


# ---------------------------------------------------------------- state codec


def _uuid(value: Any) -> UUID | None:
    return None if value is None else UUID(str(value))


def dump_state(s: SagaState) -> dict[str, Any]:
    return {
        "order_id": str(s.order_id),
        "status": s.status.name,
        "step": s.step.name,
        "reservation_id": None if s.reservation_id is None else str(s.reservation_id),
        "payment_id": None if s.payment_id is None else str(s.payment_id),
        "deadline": None if s.deadline is None else s.deadline.isoformat(),
        "failure_reason": s.failure_reason,
        "attempts": s.attempts,
        "amount_cents": s.amount_cents,
        "compensations": [c.name for c in s.compensations],
        "seen_callbacks": sorted(s.seen_callbacks),
        "captured": s.captured,
    }


def load_state(d: dict[str, Any]) -> SagaState:
    deadline = d.get("deadline")
    return SagaState(
        order_id=UUID(d["order_id"]),
        status=SagaStatus[d["status"]],
        step=Step[d["step"]],
        reservation_id=_uuid(d.get("reservation_id")),
        payment_id=_uuid(d.get("payment_id")),
        deadline=None if deadline is None else datetime.fromisoformat(deadline),
        failure_reason=d.get("failure_reason"),
        attempts=int(d.get("attempts", 0)),
        amount_cents=int(d.get("amount_cents", 0)),
        compensations=tuple(Step[c] for c in d.get("compensations", ())),
        seen_callbacks=frozenset(d.get("seen_callbacks", ())),
        captured=bool(d.get("captured", False)),
    )


def deadline_due(state: SagaState, now: datetime) -> bool:
    return (
        state.status is SagaStatus.RUNNING
        and state.step in PAYMENT_STEPS
        and state.deadline is not None
        and now >= state.deadline
    )


# ---------------------------------------------------------------- results


@dataclass
class StepRecord:
    """The runner's record of one executed command (timings + HTTP detail)."""

    step: Step
    started_at: datetime
    finished_at: datetime
    detail: dict[str, Any] = field(default_factory=dict)


@dataclass
class Advanced:
    state: SagaState
    # Metric updates, applied by the caller only after the transaction commits.
    after_commit: list[Callable[[], None]] = field(default_factory=list)

    def commit_effects(self) -> None:
        for fn in self.after_commit:
            fn()


async def lock_saga(session: AsyncSession, order_id: UUID) -> SagaRow | None:
    return (
        await session.execute(select(SagaRow).where(SagaRow.order_id == order_id).with_for_update())
    ).scalar_one_or_none()


def _input_detail(inp: SagaInput) -> dict[str, Any]:
    match inp:
        case PaymentCallback():
            return {
                "input": "payment_callback",
                "kind": inp.kind,
                "callback_id": inp.callback_id,
                "payment_id": None if inp.payment_id is None else str(inp.payment_id),
            }
        case DeadlineExpired():
            return {"input": "deadline_expired"}
        case ReservationExpired():
            rid = None if inp.reservation_id is None else str(inp.reservation_id)
            return {"input": "reservation_expired", "reservation_id": rid}
        case StepFailed():
            return {"retryable": inp.retryable, "reason": inp.reason}
        case _:
            return {}


def _outcome(fresh: SagaState, new: SagaState, inp: SagaInput) -> tuple[str, bool]:
    """(outcome, stale) for the saga_steps row."""
    if isinstance(inp, StepSucceeded | StepFailed):
        stale = inp.step is not fresh.step or fresh.status in TERMINAL
        if isinstance(inp, StepSucceeded):
            return "succeeded", stale
        if (
            not stale
            and not inp.retryable
            and fresh.status is SagaStatus.COMPENSATING
            and inp.step in SKIPPABLE
        ):
            return "skipped", stale
        if inp.retryable and not stale and new.step is fresh.step and new.status is fresh.status:
            return "retry", stale
        return "failed", stale
    return "event", False


def _next_run_at(
    new: SagaState,
    emitted: bool,
    not_before: datetime | None,
    current: datetime | None,
    now: datetime,
) -> datetime | None:
    if new.status in TERMINAL:
        return None
    if command_for(new) is None:
        return new.deadline  # AWAIT_*: the claim at the deadline feeds DeadlineExpired
    if emitted:
        return not_before or now
    return current or now  # stale/no-op input: whoever moved the state already scheduled it


async def execute_local(
    session: AsyncSession, state: SagaState, step: Step
) -> StepSucceeded | StepFailed:
    """CONFIRM / CANCEL: order status + outbox event, in the caller's transaction."""
    order = (
        await session.execute(
            select(OrderRow).where(OrderRow.id == state.order_id).with_for_update()
        )
    ).scalar_one()
    if step is Step.CONFIRM:
        if state.reservation_id is None or state.payment_id is None:
            log.error("confirm_missing_ids", order_id=str(state.order_id))
            return StepFailed(Step.CONFIRM, retryable=True)
        order.status = "CONFIRMED"
        order.updated_at = func.now()
        await add_event(
            session,
            "order.confirmed",
            1,
            order.id,
            OrderConfirmedV1(
                order_id=order.id,
                user_id=order.user_id,
                total_cents=order.total_cents,
                reservation_id=state.reservation_id,
                payment_id=state.payment_id,
            ),
            producer=PRODUCER,
        )
        return StepSucceeded(Step.CONFIRM)
    # CANCEL
    reason = state.failure_reason or "internal_error"
    order.status = "CANCELLED"
    order.cancel_reason = reason
    order.updated_at = func.now()
    await add_event(
        session,
        "order.cancelled",
        1,
        order.id,
        OrderCancelledV1(order_id=order.id, user_id=order.user_id, reason=reason),
        producer=PRODUCER,
    )
    return StepSucceeded(Step.CANCEL)


def _add_step_row(
    session: AsyncSession,
    order_id: UUID,
    step: Step,
    outcome: str,
    detail: dict[str, Any],
    started_at: datetime,
    finished_at: datetime,
) -> None:
    session.add(
        SagaStepRow(
            order_id=order_id,
            step=step.value,
            outcome=outcome,
            detail=detail,
            started_at=started_at,
            finished_at=finished_at,
        )
    )


async def advance(
    session: AsyncSession,
    row: SagaRow,
    inp: SagaInput,
    now: datetime,
    *,
    record: StepRecord | None = None,
) -> Advanced:
    """Apply ``inp`` to the LOCKED saga row (caller owns the transaction and commits)."""
    result = Advanced(load_state(row.state))
    emitted = False
    not_before: datetime | None = None
    while True:
        fresh = result.state
        new, commands = decide(fresh, inp, now)
        outcome, stale = _outcome(fresh, new, inp)
        detail = {**_input_detail(inp), **(record.detail if record else {})}
        if stale:
            detail["stale"] = True
        step = record.step if record else fresh.step
        _add_step_row(
            session,
            row.order_id,
            step,
            outcome,
            detail,
            record.started_at if record else now,
            record.finished_at if record else now,
        )
        if outcome == "skipped":
            log.error(
                "saga_compensation_skipped",
                order_id=str(row.order_id),
                step=step.value,
                detail=detail,
            )
            result.after_commit.append(SAGA_COMPENSATION_SKIPPED.labels(step=step.value).inc)
        if isinstance(inp, StepSucceeded) and inp.step in LOCAL_STEPS and not stale:
            label = "confirmed" if inp.step is Step.CONFIRM else "cancelled"
            result.after_commit.append(SAGA_TOTAL.labels(result=label).inc)
        result.state = new
        emitted = bool(commands)
        not_before = commands[-1].not_before if commands else None

        # Local steps (CONFIRM/CANCEL) due now run in this same transaction.
        cmd = command_for(new)
        if not (emitted and cmd is not None and cmd.step in LOCAL_STEPS and not_before is None):
            break
        started = now
        inp = await execute_local(session, new, cmd.step)
        record = StepRecord(cmd.step, started, now, {"local": True})

    new = result.state
    row.state = dump_state(new)
    row.status = new.status.name
    row.step = new.step.value
    row.next_run_at = _next_run_at(new, emitted, not_before, row.next_run_at, now)
    row.updated_at = func.now()
    return result


async def reschedule(session: AsyncSession, order_id: UUID, next_run_at: datetime | None) -> None:
    await session.execute(
        update(SagaRow).where(SagaRow.order_id == order_id).values(next_run_at=next_run_at)
    )
