"""Unit tests: state codec, command_for, HTTP result mapping."""

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import httpx
import pytest
from opentelemetry import context as otel_context
from opentelemetry import trace
from opentelemetry.instrumentation.utils import is_instrumentation_enabled
from orders.domain.saga import (
    FailureReason,
    SagaState,
    SagaStatus,
    Step,
    StepFailed,
    command_for,
    start_saga,
)
from orders.runner import saga_parent_context
from orders.saga_store import _outcome, deadline_due, dump_state, load_state
from orders.steps import _failure
from shopflow_common.telemetry import untraced

pytestmark = pytest.mark.unit

T0 = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)
OID = UUID("01900000-0000-7000-8000-000000000001")


def test_state_round_trips_through_json() -> None:
    state = SagaState(
        order_id=OID,
        status=SagaStatus.COMPENSATING,
        step=Step.VOID,
        reservation_id=uuid4(),
        payment_id=uuid4(),
        deadline=T0 + timedelta(seconds=30),
        failure_reason="payment_timeout",
        attempts=3,
        amount_cents=4200,
        compensations=(Step.RELEASE, Step.CANCEL),
        seen_callbacks=frozenset({"a", "b"}),
        captured=True,
    )
    assert load_state(dump_state(state)) == state
    empty, _ = start_saga(OID, 100, T0)
    assert load_state(dump_state(empty)) == empty


def test_command_for_matches_step_and_key() -> None:
    state, cmds = start_saga(OID, 100, T0)
    cmd = command_for(state)
    assert cmd == cmds[0]
    assert cmd is not None and cmd.idempotency_key == f"{OID}:reserve"
    for step in (Step.AWAIT_AUTH, Step.AWAIT_CAPTURE):
        assert command_for(SagaState(OID, SagaStatus.RUNNING, step)) is None
    assert command_for(SagaState(OID, SagaStatus.CANCELLED, Step.DONE)) is None
    assert command_for(SagaState(OID, SagaStatus.COMPLETED, Step.DONE)) is None
    void = command_for(SagaState(OID, SagaStatus.COMPENSATING, Step.VOID))
    assert void is not None and void.idempotency_key == f"{OID}:void"


def test_deadline_due_only_for_running_payment_steps() -> None:
    s = SagaState(OID, SagaStatus.RUNNING, Step.AWAIT_AUTH, deadline=T0)
    assert deadline_due(s, T0)
    assert not deadline_due(s, T0 - timedelta(seconds=1))
    assert not deadline_due(SagaState(OID, SagaStatus.RUNNING, Step.COMMIT, deadline=T0), T0)
    assert not deadline_due(SagaState(OID, SagaStatus.COMPENSATING, Step.VOID, deadline=T0), T0)


def _resp(
    status: int, body: object = None, headers: dict[str, str] | None = None
) -> httpx.Response:
    return httpx.Response(status, json=body or {}, headers=headers)


@pytest.mark.parametrize(
    ("status", "retryable"),
    [
        (400, False),
        (404, False),
        (409, False),
        (422, False),
        (401, True),
        (403, True),
        (408, True),
        (429, True),
        (500, True),
        (502, True),
        (503, True),
    ],
)
def test_http_status_mapping(status: int, retryable: bool) -> None:
    assert _failure(Step.COMMIT, _resp(status)).retryable is retryable


def test_in_progress_409_is_retryable() -> None:
    assert _failure(Step.RESERVE, _resp(409, headers={"Retry-After": "1"})).retryable


def test_failure_reasons() -> None:
    stock = _failure(Step.RESERVE, _resp(409, {"detail": "insufficient_stock"}))
    assert stock == StepFailed(Step.RESERVE, False, FailureReason.INSUFFICIENT_STOCK)
    declined = _failure(Step.AUTHORIZE, _resp(422))
    assert declined.reason == FailureReason.PAYMENT_DECLINED
    assert _failure(Step.COMMIT, _resp(409, {"detail": "reservation_expired"})).reason is None


@pytest.mark.parametrize("traceparent", [None, ""])
def test_saga_parent_without_traceparent_escapes_untraced(traceparent: str | None) -> None:
    with untraced():
        token = otel_context.attach(saga_parent_context(traceparent))
        try:
            assert is_instrumentation_enabled()
            assert not trace.get_current_span().get_span_context().is_valid  # a fresh root
        finally:
            otel_context.detach(token)


def test_saga_parent_resumes_the_stored_trace() -> None:
    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    with untraced():
        ctx = saga_parent_context(f"00-{trace_id}-00f067aa0ba902b7-01")
        token = otel_context.attach(ctx)
        try:
            assert is_instrumentation_enabled()
            span = trace.get_current_span().get_span_context()
            assert format(span.trace_id, "032x") == trace_id
        finally:
            otel_context.detach(token)


def test_outcome_skipped_only_for_permanent_compensation_refusals() -> None:
    comp = SagaState(OID, SagaStatus.COMPENSATING, Step.REFUND, compensations=(Step.CANCEL,))
    after = SagaState(OID, SagaStatus.COMPENSATING, Step.CANCEL)
    assert _outcome(comp, after, StepFailed(Step.REFUND, False)) == ("skipped", False)
    assert _outcome(comp, comp, StepFailed(Step.REFUND, True)) == ("retry", False)
    void = SagaState(OID, SagaStatus.COMPENSATING, Step.VOID)
    refund = SagaState(OID, SagaStatus.COMPENSATING, Step.REFUND)
    assert _outcome(void, refund, StepFailed(Step.VOID, False)) == ("failed", False)
    # A result for a step that is no longer in flight is stale and never "skipped".
    assert _outcome(after, after, StepFailed(Step.REFUND, False)) == ("failed", True)
