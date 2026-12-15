"""SagaRunner: claims due sagas with a lease, executes their in-flight command, persists.

Per claimed saga (ruling T11 runner model):
1. read the CURRENT state and derive the in-flight command with ``command_for`` (never trust
   an older snapshot); an awaiting saga past its deadline gets ``DeadlineExpired`` instead;
2. execute the command over HTTP OUTSIDE any transaction (``Idempotency-Key`` =
   ``{order_id}:{step}``), inside a span whose parent is the stored traceparent;
3. in ONE transaction re-lock the row, ``decide`` on the fresh state (a stale result is a
   no-op), persist state + step row + order status + outbox events, set ``next_run_at`` and
   clear the lease.

Crash-resume needs nothing special: the lease expires, another claim re-derives the same
command with the same key, and catalog/payments replay their stored response.
"""

import asyncio
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from uuid import UUID

import structlog
from opentelemetry import trace
from opentelemetry.context import Context
from shopflow_common.metrics import SAGA_STEP_SECONDS
from shopflow_common.telemetry import stored_context, untraced
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from orders.db.models import OrderLineRow, OrderRow, SagaRow
from orders.domain.saga import LOCAL_STEPS, DeadlineExpired, SagaInput, command_for
from orders.saga_store import (
    Advanced,
    StepRecord,
    advance,
    deadline_due,
    execute_local,
    load_state,
    lock_saga,
)
from orders.steps import OrderData, StepExecutor

log = structlog.get_logger("orders.runner")
tracer = trace.get_tracer("orders.saga")

Clock = Callable[[], datetime]


def utcnow() -> datetime:
    return datetime.now(UTC)


def saga_parent_context(traceparent: str | None) -> Context:
    """Parent context of a saga step span: the stored trace, else a fresh root.

    Always built on an empty context, so a step never inherits the caller's span or an
    ``untraced()`` suppression (e.g. a claim loop), even when no traceparent was stored.
    """
    return stored_context({"traceparent": traceparent} if traceparent else None)


_CLAIM = text(
    "UPDATE sagas SET lease_until = :lease_until, lease_owner = :me "
    "WHERE order_id IN ("
    "  SELECT order_id FROM sagas "
    "  WHERE status IN ('RUNNING', 'COMPENSATING') AND next_run_at <= :now "
    "    AND (lease_until IS NULL OR lease_until < :now) "
    "  ORDER BY next_run_at FOR UPDATE SKIP LOCKED LIMIT :limit"
    ") RETURNING order_id"
)


class SagaRunner:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        executor: StepExecutor,
        *,
        owner: str | None = None,
        clock: Clock = utcnow,
        batch: int = 20,
        lease_seconds: int = 60,
        poll: float = 0.2,
    ) -> None:
        self._sessions = sessions
        self._executor = executor
        self.owner = owner or f"runner-{uuid.uuid4().hex[:12]}"
        self._clock = clock
        self._batch = batch
        self._lease = timedelta(seconds=lease_seconds)
        self._poll = poll

    async def run(self) -> None:
        while True:
            try:
                n = await self.run_once()
            except Exception:  # noqa: BLE001 - DB blip: keep the loop alive
                log.error("saga_runner_iteration_failed", exc_info=True)
                n = 0
            if n == 0:
                await asyncio.sleep(self._poll)

    async def run_once(self) -> int:
        """Claim due sagas and process them concurrently. Returns the number claimed."""
        ids = await self.claim()
        if ids:
            await asyncio.gather(*(self._process_safely(oid) for oid in ids))
        return len(ids)

    async def claim(self) -> list[UUID]:
        now = self._clock()
        # The claim polls 5x/s: untraced, or every idle poll is a root trace. A claimed saga
        # is processed (and traced) under its own stored traceparent in process().
        with untraced():
            async with self._sessions() as session, session.begin():
                rows = await session.execute(
                    _CLAIM,
                    {
                        "now": now,
                        "lease_until": now + self._lease,
                        "me": self.owner,
                        "limit": self._batch,
                    },
                )
                return [r[0] for r in rows]

    async def _process_safely(self, order_id: UUID) -> None:
        try:
            await self.process(order_id)
        except Exception:  # noqa: BLE001 - the lease expires and another claim retries
            log.error("saga_process_failed", order_id=str(order_id), exc_info=True)

    async def _load(self, order_id: UUID) -> tuple[SagaRow, OrderData]:
        async with self._sessions() as session:
            row = (
                await session.execute(select(SagaRow).where(SagaRow.order_id == order_id))
            ).scalar_one()
            order = (
                await session.execute(select(OrderRow).where(OrderRow.id == order_id))
            ).scalar_one()
            lines = (
                await session.execute(
                    select(OrderLineRow.product_id, OrderLineRow.qty)
                    .where(OrderLineRow.order_id == order_id)
                    .order_by(OrderLineRow.product_id)
                )
            ).all()
        data = OrderData(
            order.user_id, [(p, q) for p, q in lines], order.customer_lat, order.customer_lon
        )
        return row, data

    async def process(self, order_id: UUID) -> None:
        with untraced():  # only finds the stored traceparent; the step itself is traced below
            row, order = await self._load(order_id)
        state = load_state(row.state)
        parent = saga_parent_context(row.traceparent)
        with tracer.start_as_current_span(f"saga {state.step.value}", context=parent) as span:
            span.set_attribute("order.id", str(order_id))
            span.set_attribute("saga.step", state.step.value)
            now = self._clock()
            cmd = command_for(state)
            if deadline_due(state, now):
                await self._persist(order_id, DeadlineExpired(), None)
            elif cmd is None:
                await self._persist(order_id, None, None)  # nothing due: reschedule only
            elif cmd.step in LOCAL_STEPS:
                await self._persist_local(order_id)
            else:
                started = self._clock()
                t0 = time.perf_counter()
                result, detail = await self._executor.execute(cmd, state, order)
                SAGA_STEP_SECONDS.labels(step=cmd.step.value).observe(time.perf_counter() - t0)
                span.set_attribute("saga.result", type(result).__name__)
                record = StepRecord(cmd.step, started, self._clock(), detail)
                await self._persist(order_id, result, record)

    def _release(self, row: SagaRow) -> None:
        if row.lease_owner == self.owner:
            row.lease_until = None
            row.lease_owner = None

    async def _persist(
        self, order_id: UUID, inp: SagaInput | None, record: StepRecord | None
    ) -> None:
        now = self._clock()
        done: Advanced | None = None
        async with self._sessions() as session, session.begin():
            row = await lock_saga(session, order_id)
            if row is None:
                return
            if inp is not None:
                done = await advance(session, row, inp, now, record=record)
            else:
                fresh = load_state(row.state)
                if command_for(fresh) is None and not deadline_due(fresh, now):
                    row.next_run_at = fresh.deadline
            self._release(row)
        if done is not None:
            done.commit_effects()

    async def _persist_local(self, order_id: UUID) -> None:
        now = self._clock()
        done: Advanced | None = None
        async with self._sessions() as session, session.begin():
            row = await lock_saga(session, order_id)
            if row is None:
                return
            fresh = load_state(row.state)
            cmd = command_for(fresh)
            if cmd is not None and cmd.step in LOCAL_STEPS:
                t0 = time.perf_counter()
                result = await execute_local(session, fresh, cmd.step)
                SAGA_STEP_SECONDS.labels(step=cmd.step.value).observe(time.perf_counter() - t0)
                record = StepRecord(cmd.step, now, self._clock(), {"local": True})
                done = await advance(session, row, result, now, record=record)
            self._release(row)
        if done is not None:
            done.commit_effects()
