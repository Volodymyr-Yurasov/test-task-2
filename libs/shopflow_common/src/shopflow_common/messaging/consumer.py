"""Event consumer: inbox dedup, per-(producer, aggregate) ordering, retry and DLQ.

A consumer subscribes to its producers' whole streams. Per message, ONE database
transaction covers the inbox insert, the position update and the handler; the broker ack
happens only after the commit, so a crash in between causes a redelivery that the inbox
deduplicates. A registered event type without a handler is "ignored": it goes through
the same ordering logic and advances the position without a handler call. Parked
successors that an applied event unblocks are then drained, each in its OWN transaction.

Failures:
- poison (unparseable, unregistered type/version, invalid payload) -> `svc.dlq`
  immediately, no retries;
- an exception raised by the handler itself (HandlerError) -> roll back, republish the
  original message to `svc.retry.<n>` (TTL queue that dead-letters back to `svc.events`),
  wait for the publisher confirm, then ack. The `max_attempts`-th failure -> `svc.dlq`;
- infrastructure errors (database, broker, network) and anything else outside the handler
  -> no attempt is counted: capped exponential backoff, then nack(requeue=True) (or a
  reconnect when the channel itself is gone).
"""

import asyncio
import json
from collections.abc import Awaitable, Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any
from uuid import UUID

import aio_pika
import aiormq.exceptions
import structlog
from aio_pika.abc import AbstractConnection, AbstractIncomingMessage
from opentelemetry import propagate, trace
from opentelemetry.context import Context
from opentelemetry.propagators.textmap import Getter
from opentelemetry.trace import SpanKind, Status, StatusCode
from sqlalchemy import bindparam, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import (
    DBAPIError,
    DisconnectionError,
    InterfaceError,
    OperationalError,
)
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from shopflow_common.events import registry
from shopflow_common.events.envelope import EventEnvelope
from shopflow_common.messaging.inbox import Duplicate, Park, Process, decide_order
from shopflow_common.messaging.topology import (
    RetryPublisher,
    dlq_queue,
    events_queue,
    retry_queue,
)
from shopflow_common.outbox.relay import backoff_delay
from shopflow_common.telemetry import untraced

log = structlog.get_logger()

Handler = Callable[[AsyncSession, EventEnvelope[Any]], Awaitable[None]]

RETRY_COUNT_HEADER = "x-retry-count"
DEATH_REASON_HEADER = "x-death-reason"
FAILED_AT_HEADER = "x-failed-at"
GAP_REASON = "gap"
# The spec's "DLQ after 5 failed attempts": 5 handler runs, i.e. 4 retries (1, 2, 4, 8 s).
DEFAULT_RETRY_DELAYS: tuple[float, ...] = (1, 2, 4, 8)
DEFAULT_MAX_ATTEMPTS = 5
DEFAULT_INBOX_RETENTION = timedelta(days=7)
DEFAULT_MAX_INFRA_REQUEUES = 20
PRUNE_INTERVAL = 3600.0
PRUNE_BATCH = 10_000
MAX_REASON_LEN = 1000

_INSERT_INBOX = text(
    "INSERT INTO inbox (message_id, producer, aggregate_id, aggregate_seq, status, body, "
    "headers) VALUES (:message_id, :producer, :aggregate_id, :aggregate_seq, 'processed', "
    ":body, :headers) ON CONFLICT (message_id) DO NOTHING RETURNING message_id"
).bindparams(bindparam("body", type_=JSONB), bindparam("headers", type_=JSONB))
_ENSURE_POSITION = text(
    "INSERT INTO consumer_position (producer, aggregate_id, last_seq) VALUES (:p, :a, 0) "
    "ON CONFLICT (producer, aggregate_id) DO NOTHING"
)
_LOCK_POSITION = text(
    "SELECT last_seq FROM consumer_position WHERE producer = :p AND aggregate_id = :a FOR UPDATE"
)
_SET_POSITION = text(
    "UPDATE consumer_position SET last_seq = :s WHERE producer = :p AND aggregate_id = :a"
)
_PARK = text("UPDATE inbox SET status = 'parked' WHERE message_id = :m")
_NEXT_PARKED = text(
    "SELECT message_id, body, headers FROM inbox WHERE producer = :p AND aggregate_id = :a "
    "AND aggregate_seq = :s AND status = 'parked' ORDER BY received_at LIMIT 1 FOR UPDATE"
)
_MARK_PROCESSED = text("UPDATE inbox SET status = 'processed' WHERE message_id = :m")
_PARKED_GROUPS = text("SELECT DISTINCT producer, aggregate_id FROM inbox WHERE status = 'parked'")
_STILL_PARKED = text(
    "SELECT message_id FROM inbox WHERE message_id = :m AND status = 'parked' FOR UPDATE"
)
_GAP_GROUPS = text(
    "SELECT DISTINCT producer, aggregate_id FROM inbox WHERE status = 'parked' "
    "AND received_at < now() - CAST(:age AS interval)"
)
_GAP_ROWS = text(
    "SELECT message_id, body, headers FROM inbox WHERE producer = :p AND aggregate_id = :a "
    "AND status = 'parked' AND received_at < now() - CAST(:age AS interval) "
    "ORDER BY aggregate_seq FOR UPDATE"
)
_DELETE = text("DELETE FROM inbox WHERE message_id = ANY(:ids)")
_PRUNE = text(
    "DELETE FROM inbox WHERE message_id IN (SELECT message_id FROM inbox "
    "WHERE status = 'processed' AND received_at < now() - CAST(:age AS interval) "
    "LIMIT :batch)"
)


class HandlerError(Exception):
    """An exception raised by the handler itself: the only failure that is retried with a
    counted attempt and eventually dead-lettered."""

    def __init__(self, cause: BaseException) -> None:
        super().__init__(failure_reason(cause))
        self.cause = cause


# SQLSTATE classes that mean "the database is unreachable", not "this message is bad":
# 08 connection exception, 57 operator intervention (admin shutdown, cannot connect now),
# 53 insufficient resources (too many connections, out of memory/disk).
_CONNECTION_SQLSTATE_CLASSES = frozenset({"08", "57", "53"})
_BROKER_ERRORS: tuple[type[BaseException], ...] = (
    aiormq.exceptions.AMQPConnectionError,
    aiormq.exceptions.AMQPChannelError,
    aiormq.exceptions.ChannelInvalidStateError,
)


def _is_connection_level_db_error(exc: DBAPIError) -> bool:
    if exc.connection_invalidated:
        return True
    if not isinstance(exc, OperationalError | InterfaceError):
        return False  # DataError, IntegrityError, ProgrammingError, InternalError, ...
    orig = exc.orig
    driver_error = getattr(orig, "__cause__", None)
    # asyncpg's client-side DataError (e.g. an int out of int32 range) subclasses its
    # InterfaceError, which SQLAlchemy maps to InterfaceError: it is about the data.
    if isinstance(driver_error, ValueError) or isinstance(orig, ValueError):
        return False
    sqlstate = getattr(orig, "sqlstate", None) or getattr(driver_error, "sqlstate", None)
    if sqlstate:
        return str(sqlstate)[:2] in _CONNECTION_SQLSTATE_CLASSES
    return True  # no SQLSTATE: raised client-side by the connection (closed, reset, ...)


def is_infrastructure_error(exc: BaseException) -> bool:
    """True ONLY for connection-level failures (database or broker unreachable), which
    never count as an attempt. Everything else - DataError, IntegrityError,
    ProgrammingError, a failed transaction, a bug - is deterministic for the message and
    counts as an attempt (retry -> DLQ), so it can never halt the queue.
    """
    if isinstance(exc, HandlerError):
        return False
    if isinstance(exc, DBAPIError):
        return _is_connection_level_db_error(exc)
    return isinstance(exc, (DisconnectionError, PoolTimeoutError, OSError, *_BROKER_ERRORS))


@dataclass(frozen=True)
class Retry:
    routing_key: str
    retry_count: int


@dataclass(frozen=True)
class DeadLetter:
    routing_key: str


def retry_count(headers: Mapping[str, Any]) -> int:
    try:
        return max(0, int(headers.get(RETRY_COUNT_HEADER) or 0))
    except (TypeError, ValueError):
        return 0


def retry_decision(
    headers: Mapping[str, Any], service: str, *, max_attempts: int
) -> Retry | DeadLetter:
    """Where a failed message goes next. `x-retry-count` = retries so far, so the failing
    run was attempt count+1; the `max_attempts`-th failure goes to the DLQ."""
    count = retry_count(headers)
    if count + 1 >= max_attempts:
        return DeadLetter(dlq_queue(service))
    return Retry(retry_queue(service, count + 1), count + 1)


def failure_reason(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {exc}"[:MAX_REASON_LEN]


def jsonable(value: Any) -> Any:
    """AMQP header values (datetimes, bytes, nested tables) -> JSON-safe values."""
    if value is None or isinstance(value, str | bool | int | float):
        return value
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, bytes | bytearray):
        return bytes(value).decode("utf-8", "replace")
    if isinstance(value, Mapping):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [jsonable(v) for v in value]
    return str(value)


class _HeaderGetter(Getter[Mapping[str, Any]]):
    def get(self, carrier: Mapping[str, Any], key: str) -> list[str] | None:
        value = carrier.get(key)
        if value is None:
            return None
        if isinstance(value, bytes | bytearray):
            value = bytes(value).decode("utf-8", "replace")
        return [str(value)]

    def keys(self, carrier: Mapping[str, Any]) -> list[str]:
        return list(carrier.keys())


_GETTER = _HeaderGetter()


class EventConsumer:
    """Consumes `<service>.events` (prefetch 1, sequential) and dispatches to handlers.

    Handlers are keyed by routing key (e.g. "order.confirmed.v1"); they run inside the
    consumer's transaction and must not commit. Registered events without a handler are
    ignored in order. Retry TTLs live on the pre-declared retry queues; `retry_delays`
    documents them and bounds `max_attempts` (max_attempts - 1 retries).
    """

    def __init__(
        self,
        service: str,
        session_factory: async_sessionmaker[AsyncSession],
        handlers: dict[str, Handler],
        *,
        amqp_url: str,
        retry_delays: tuple[float, ...] = DEFAULT_RETRY_DELAYS,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        gap_timeout: timedelta = timedelta(minutes=10),
        inbox_retention: timedelta = DEFAULT_INBOX_RETENTION,
        timeout: float = 5.0,
        max_infra_requeues: int = DEFAULT_MAX_INFRA_REQUEUES,
    ) -> None:
        if max_attempts < 1 or max_attempts - 1 > len(retry_delays):
            raise ValueError("max_attempts - 1 must not exceed the number of retry levels")
        self._service = service
        self._sf = session_factory
        self._handlers = dict(handlers)
        self._url = amqp_url
        self._delays = retry_delays
        self._max_attempts = max_attempts
        self._gap_timeout = gap_timeout
        self._retention = inbox_retention
        self._timeout = timeout
        self._queue = events_queue(service)
        self._publisher = RetryPublisher(amqp_url, timeout=timeout)
        self._failures = 0
        self._max_infra_requeues = max_infra_requeues
        self._infra_streak: tuple[str, int] = ("", 0)
        self._sweep_interval = max(0.1, min(60.0, gap_timeout.total_seconds() / 2))

    # ---- per-message processing -------------------------------------------------------

    @contextmanager
    def _span(self, name: str, headers: Mapping[str, Any], message_id: str) -> Iterator[Any]:
        ctx = propagate.extract(headers, context=Context(), getter=_GETTER)
        tracer = trace.get_tracer("shopflow_common.messaging")
        with tracer.start_as_current_span(
            name,
            context=ctx,
            kind=SpanKind.CONSUMER,
            attributes={
                "messaging.system": "rabbitmq",
                "messaging.destination.name": self._queue,
                "messaging.operation": "process",
                "messaging.message.id": message_id,
            },
        ) as span:
            yield span

    async def _call_handler(
        self, handler: Handler | None, session: AsyncSession, envelope: EventEnvelope[Any]
    ) -> None:
        """Run the handler (None = ignored event); its own failures become HandlerError."""
        if handler is None:
            log.debug("consumer_event_ignored", message_id=str(envelope.message_id))
            return
        try:
            await handler(session, envelope)
        except Exception as exc:
            if is_infrastructure_error(exc):
                raise
            raise HandlerError(exc) from exc

    async def _run_in_savepoint(
        self, handler: Handler | None, session: AsyncSession, envelope: EventEnvelope[Any]
    ) -> None:
        """Run the handler inside a SAVEPOINT. A handler exception, or failing to release
        the savepoint (e.g. the handler swallowed an IntegrityError and left the
        transaction aborted), is the handler's failure."""
        if handler is None:
            await self._call_handler(None, session, envelope)
            return
        try:
            async with session.begin_nested():
                await self._call_handler(handler, session, envelope)
        except HandlerError:
            raise
        except Exception as exc:
            if is_infrastructure_error(exc):
                raise
            raise HandlerError(exc) from exc

    def _infra_requeue_allowed(self, message_id: str) -> bool:
        """Count consecutive infrastructure requeues of the same message (safety cap)."""
        last_id, n = self._infra_streak
        n = n + 1 if last_id == message_id else 1
        self._infra_streak = (message_id, n)
        return n <= self._max_infra_requeues

    async def handle(self, message: AbstractIncomingMessage) -> None:
        """Process one delivery and settle it (ack only after commit or confirmed republish)."""
        headers: dict[str, Any] = dict(message.headers or {})
        message_id = message.message_id or ""
        with self._span(f"{self._queue} process", headers, message_id) as span:
            try:
                envelope = registry.parse_envelope(message.body)
            # JSON/Unicode errors, UnknownEventError, ValidationError (all ValueError);
            # TypeError for structurally odd JSON such as a list as "type".
            except (ValueError, TypeError) as exc:
                reason = failure_reason(exc)
                span.set_status(Status(StatusCode.ERROR, reason))
                log.error(
                    "consumer_poison_message",
                    service=self._service,
                    message_id=message_id,
                    reason=reason,
                )
                await self._dead_letter(
                    message.body, headers, message.message_id, message.content_type, reason
                )
                await message.ack()
                return
            key = registry.routing_key(envelope.type, envelope.version)
            span.set_attribute("shopflow.event.type", key)
            try:
                advanced = await self._apply(
                    envelope, self._handlers.get(key), message.body, headers
                )
            except Exception as exc:  # noqa: BLE001 - classified below
                cause = exc.cause if isinstance(exc, HandlerError) else exc
                span.record_exception(cause)
                span.set_status(Status(StatusCode.ERROR, failure_reason(cause)))
                if is_infrastructure_error(exc):
                    if self._infra_requeue_allowed(message_id):
                        # Database/broker unreachable: not the message's fault, no attempt.
                        self._failures += 1
                        delay = backoff_delay(self._failures)
                        log.warning(
                            "consumer_infrastructure_error",
                            service=self._service,
                            message_id=message_id,
                            error=failure_reason(exc),
                            backoff_s=delay,
                        )
                        await asyncio.sleep(delay)
                        await message.nack(requeue=True)  # raises if the channel is gone
                        return
                    log.error(
                        "consumer_infrastructure_requeue_cap",
                        service=self._service,
                        message_id=message_id,
                        requeues=self._max_infra_requeues,
                        error=failure_reason(exc),
                    )
                elif not isinstance(exc, HandlerError):
                    log.error(
                        "consumer_processing_error",
                        service=self._service,
                        message_id=message_id,
                        error=failure_reason(exc),
                    )
                # Counted attempt: handler failure or a deterministic processing error.
                await self._retry_or_dead_letter(
                    message.body, headers, message.message_id, message.content_type, cause
                )
                await message.ack()
                self._infra_streak = ("", 0)
                return
            await message.ack()
            self._failures = 0
            self._infra_streak = ("", 0)
        if advanced:
            await self._drain_safely(envelope.producer, envelope.aggregate_id)

    async def _apply(
        self,
        envelope: EventEnvelope[Any],
        handler: Handler | None,
        body: bytes,
        headers: Mapping[str, Any],
    ) -> bool:
        """One transaction for the message. True when parked successors may be drainable
        (position advanced, parked, or a redelivery that may follow a crash)."""
        p, a, seq = envelope.producer, envelope.aggregate_id, envelope.aggregate_seq
        ids = {"p": p, "a": a}
        async with self._sf() as session, session.begin():
            inserted = (
                await session.execute(
                    _INSERT_INBOX,
                    {
                        "message_id": envelope.message_id,
                        "producer": p,
                        "aggregate_id": a,
                        "aggregate_seq": seq,
                        "body": json.loads(body),
                        "headers": jsonable(headers),
                    },
                )
            ).first()
            if inserted is None:
                log.info("consumer_duplicate", message_id=str(envelope.message_id))
                return True
            await session.execute(_ENSURE_POSITION, ids)
            last: int = (await session.execute(_LOCK_POSITION, ids)).scalar_one()
            match decide_order(last, seq):
                case Duplicate():
                    log.warning(
                        "consumer_stale_event",
                        message_id=str(envelope.message_id),
                        producer=p,
                        aggregate_id=str(a),
                        seq=seq,
                        last_seq=last,
                    )
                    return False
                case Park():
                    await session.execute(_PARK, {"m": envelope.message_id})
                    log.info(
                        "consumer_event_parked",
                        message_id=str(envelope.message_id),
                        producer=p,
                        aggregate_id=str(a),
                        seq=seq,
                        last_seq=last,
                    )
                    return True  # cheap: a stranded predecessor may already be drainable
                case Process():
                    await self._run_in_savepoint(handler, session, envelope)
                    await session.execute(_SET_POSITION, {**ids, "s": seq})
                    return True
        raise AssertionError("unreachable")  # pragma: no cover

    async def _drain_safely(self, producer: str, aggregate_id: UUID) -> None:
        try:
            # Untraced lookups (usually nothing is parked); a parked event that is applied gets
            # its own span from its stored headers (_span never inherits the suppression).
            with untraced():
                await self.drain(producer, aggregate_id)
        except Exception:  # noqa: BLE001 - rows stay parked; redelivery/sweeper retry it
            log.warning(
                "consumer_drain_failed",
                service=self._service,
                producer=producer,
                aggregate_id=str(aggregate_id),
                exc_info=True,
            )

    async def drain(self, producer: str, aggregate_id: UUID) -> int:
        """Apply parked successors last+1, last+2, ... each in its OWN transaction.

        If a parked event's handler fails, that transaction is rolled back; then, in a new
        transaction under the position lock, its stored body and headers go through the
        retry path as attempt 1 (publisher confirm before commit) and its inbox row is
        deleted. Draining then stops. Returns the number applied.
        """
        ids = {"p": producer, "a": aggregate_id}
        applied = 0
        while True:
            async with self._sf() as session:
                try:
                    async with session.begin():
                        last = (await session.execute(_LOCK_POSITION, ids)).scalar_one_or_none()
                        if last is None:
                            return applied
                        row = (await session.execute(_NEXT_PARKED, {**ids, "s": last + 1})).first()
                        if row is None:
                            return applied
                        stored_headers = dict(row.headers or {})
                        body = json.dumps(row.body).encode()
                        try:
                            envelope = registry.parse_envelope(row.body)
                        except (ValueError, TypeError) as exc:  # registry changed meanwhile
                            await self._dead_letter(
                                body,
                                stored_headers,
                                str(row.message_id),
                                "application/json",
                                failure_reason(exc),
                            )
                            await session.execute(_DELETE, {"ids": [row.message_id]})
                            return applied
                        key = registry.routing_key(envelope.type, envelope.version)
                        with self._span(
                            f"{self._queue} process parked", stored_headers, str(row.message_id)
                        ):
                            await self._run_in_savepoint(self._handlers.get(key), session, envelope)
                        await session.execute(_MARK_PROCESSED, {"m": row.message_id})
                        await session.execute(_SET_POSITION, {**ids, "s": last + 1})
                        log.info(
                            "consumer_parked_applied", message_id=str(row.message_id), seq=last + 1
                        )
                except HandlerError as exc:
                    assert row is not None  # HandlerError only comes from a selected row
                    await self._retry_parked(
                        session, ids, row.message_id, body, stored_headers, exc
                    )
                    return applied
            applied += 1

    async def _retry_parked(
        self,
        session: AsyncSession,
        ids: dict[str, Any],
        message_id: UUID,
        body: bytes,
        stored_headers: dict[str, Any],
        exc: HandlerError,
    ) -> None:
        async with session.begin():
            await session.execute(_LOCK_POSITION, ids)
            if (await session.execute(_STILL_PARKED, {"m": message_id})).first() is None:
                return  # someone else (another replica's sweep) already dealt with it
            first_attempt = {k: v for k, v in stored_headers.items() if k != RETRY_COUNT_HEADER}
            await self._retry_or_dead_letter(
                body, first_attempt, str(message_id), "application/json", exc.cause
            )
            await session.execute(_DELETE, {"ids": [message_id]})

    async def drain_all(self) -> int:
        """Drain every aggregate that has parked rows, whatever their age (startup and
        every sweep pass). Each aggregate is guarded separately. Returns the count."""
        async with self._sf() as session:
            groups = (await session.execute(_PARKED_GROUPS)).all()
        applied = 0
        for producer, aggregate_id in groups:
            try:
                applied += await self.drain(producer, aggregate_id)
            except Exception:  # noqa: BLE001 - one bad aggregate must not stop the others
                log.warning(
                    "consumer_drain_failed",
                    service=self._service,
                    producer=producer,
                    aggregate_id=str(aggregate_id),
                    exc_info=True,
                )
        return applied

    async def _retry_or_dead_letter(
        self,
        body: bytes,
        headers: Mapping[str, Any],
        message_id: str | None,
        content_type: str | None,
        exc: BaseException,
    ) -> None:
        decision = retry_decision(headers, self._service, max_attempts=self._max_attempts)
        reason = failure_reason(exc)
        if isinstance(decision, DeadLetter):
            log.error(
                "consumer_attempts_exhausted",
                service=self._service,
                message_id=message_id,
                reason=reason,
                exc_info=exc,
            )
            await self._dead_letter(body, headers, message_id, content_type, reason)
            return
        log.warning(
            "consumer_handler_failed",
            service=self._service,
            message_id=message_id,
            retry=decision.retry_count,
            delay_s=self._delays[decision.retry_count - 1],
            exc_info=exc,
        )
        await self._publisher.publish(
            decision.routing_key,
            body,
            {**headers, RETRY_COUNT_HEADER: decision.retry_count},
            message_id=message_id,
            content_type=content_type,
        )

    async def _dead_letter(
        self,
        body: bytes,
        headers: Mapping[str, Any],
        message_id: str | None,
        content_type: str | None,
        reason: str,
    ) -> None:
        await self._publisher.publish(
            dlq_queue(self._service),
            body,
            {
                **headers,
                DEATH_REASON_HEADER: reason,
                FAILED_AT_HEADER: datetime.now(UTC).isoformat(),
            },
            message_id=message_id,
            content_type=content_type,
        )
        try:
            await self._publisher.refresh_dlq_gauge(self._service)
        except Exception:  # noqa: BLE001 - the message is safely in the DLQ already
            log.warning("dlq_gauge_refresh_failed", service=self._service, exc_info=True)

    # ---- maintenance: gap sweeper and inbox retention ---------------------------------

    async def sweep_gaps(self) -> int:
        """Drain every parked aggregate, then move parked events older than gap_timeout to
        the DLQ (reason "gap").

        Per aggregate, the consumer_position row lock serializes the move with the
        consumer (and with other replicas); rows are deleted only after their DLQ publish
        is confirmed. Each aggregate is guarded separately. Returns the number moved.
        """
        await self.drain_all()
        params = {"age": self._gap_timeout}
        async with self._sf() as session:
            groups = (await session.execute(_GAP_GROUPS, params)).all()
        moved = 0
        for producer, aggregate_id in groups:
            try:
                moved += await self._dead_letter_gap(producer, aggregate_id)
            except Exception:  # noqa: BLE001 - one bad aggregate must not stop the others
                log.warning(
                    "consumer_gap_sweep_failed",
                    service=self._service,
                    producer=producer,
                    aggregate_id=str(aggregate_id),
                    exc_info=True,
                )
        return moved

    async def _dead_letter_gap(self, producer: str, aggregate_id: UUID) -> int:
        ids = {"p": producer, "a": aggregate_id}
        async with self._sf() as session, session.begin():
            await session.execute(_LOCK_POSITION, ids)
            rows = (await session.execute(_GAP_ROWS, {**ids, "age": self._gap_timeout})).all()
            for row in rows:
                await self._dead_letter(
                    json.dumps(row.body).encode(),
                    row.headers,
                    str(row.message_id),
                    "application/json",
                    GAP_REASON,
                )
            if rows:
                await session.execute(_DELETE, {"ids": [r.message_id for r in rows]})
        if rows:
            log.error(
                "consumer_gap_dead_lettered",
                service=self._service,
                producer=producer,
                aggregate_id=str(aggregate_id),
                count=len(rows),
            )
        return len(rows)

    async def prune_inbox(self, older_than: timedelta = DEFAULT_INBOX_RETENTION) -> int:
        """Delete processed inbox rows older than `older_than` (in batches).

        consumer_position is kept, so a very late redelivery of a pruned message is still
        recognised as stale. Parked rows are left to the gap sweeper. Returns the count.
        """
        total = 0
        while True:
            async with self._sf() as session, session.begin():
                result = await session.execute(_PRUNE, {"age": older_than, "batch": PRUNE_BATCH})
            n = int(getattr(result, "rowcount", 0) or 0)
            total += n
            if n < PRUNE_BATCH:
                if total:
                    log.info("consumer_inbox_pruned", service=self._service, count=total)
                return total

    async def _maintenance_loop(self) -> None:
        loop = asyncio.get_running_loop()
        next_prune = loop.time()
        while True:
            await asyncio.sleep(self._sweep_interval)
            with untraced():  # periodic housekeeping: no root trace per sweep
                try:
                    await self.sweep_gaps()
                except Exception:  # noqa: BLE001 - DB/broker hiccup: try again next round
                    log.warning("consumer_gap_sweep_failed", service=self._service, exc_info=True)
                if loop.time() >= next_prune:
                    try:
                        await self.prune_inbox(self._retention)
                        next_prune = loop.time() + PRUNE_INTERVAL
                    except Exception:  # noqa: BLE001
                        log.warning(
                            "consumer_inbox_prune_failed", service=self._service, exc_info=True
                        )

    # ---- main loop --------------------------------------------------------------------

    async def _consume(self) -> None:
        conn: AbstractConnection = await aio_pika.connect(self._url, timeout=self._timeout)
        try:
            channel = await conn.channel(publisher_confirms=False)
            await channel.set_qos(prefetch_count=1)
            queue = await channel.get_queue(self._queue, ensure=True)  # passive declare
            log.info("consumer_started", service=self._service, queue=self._queue)
            with untraced():  # startup housekeeping (runs on every reconnect)
                try:  # the gauge reflects the real DLQ size from startup, not the first failure
                    await self._publisher.refresh_dlq_gauge(self._service)
                except Exception:  # noqa: BLE001
                    log.warning("dlq_gauge_refresh_failed", service=self._service, exc_info=True)
                try:  # recover parked successors stranded by a crash between ack and drain
                    await self.drain_all()
                except Exception:  # noqa: BLE001
                    log.warning(
                        "consumer_startup_drain_failed", service=self._service, exc_info=True
                    )
            async with queue.iterator() as messages:
                async for message in messages:
                    await self.handle(message)
        finally:
            try:
                await asyncio.wait_for(conn.close(), timeout=2)
            except Exception:  # noqa: BLE001 - connection may already be dead
                pass

    async def run(self) -> None:
        """Consume until cancelled; reconnects after broker restarts, backs off on errors.
        Also runs the gap sweeper and inbox retention periodically."""
        maintenance = asyncio.create_task(self._maintenance_loop())
        try:
            while True:
                try:
                    await self._consume()
                    log.warning("consumer_disconnected", service=self._service)
                except Exception:  # noqa: BLE001 - CancelledError is not an Exception
                    log.error("consumer_iteration_failed", service=self._service, exc_info=True)
                self._failures += 1
                await asyncio.sleep(backoff_delay(self._failures))
        finally:
            maintenance.cancel()
            await asyncio.gather(maintenance, return_exceptions=True)
            await asyncio.shield(self.close())

    async def close(self) -> None:
        await self._publisher.close()
