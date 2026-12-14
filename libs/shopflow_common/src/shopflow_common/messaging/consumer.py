"""Event consumer: inbox dedup, per-(producer, aggregate) ordering, retry and DLQ.

Per message, ONE database transaction covers the inbox insert, the position update and
the handler (plus any parked successors it unblocks). The broker ack happens only after
the commit, so a crash in between causes a redelivery that the inbox deduplicates.

Failures:
- poison (unparseable, unknown type/version, invalid payload, no handler) -> `svc.dlq`
  immediately, no retries;
- anything else (handler error, database unavailable, ...) -> roll back, republish the
  original message to `svc.retry.<n>` (TTL queue that dead-letters back to `svc.events`),
  wait for the publisher confirm, then ack. After `max_attempts` retries -> `svc.dlq`.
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
import structlog
from aio_pika.abc import AbstractConnection, AbstractIncomingMessage
from opentelemetry import propagate, trace
from opentelemetry.propagators.textmap import Getter
from opentelemetry.trace import SpanKind, Status, StatusCode
from sqlalchemy import bindparam, text
from sqlalchemy.dialects.postgresql import JSONB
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

log = structlog.get_logger()

Handler = Callable[[AsyncSession, EventEnvelope[Any]], Awaitable[None]]

RETRY_COUNT_HEADER = "x-retry-count"
DEATH_REASON_HEADER = "x-death-reason"
FAILED_AT_HEADER = "x-failed-at"
GAP_REASON = "gap"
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


class NoHandlerError(ValueError):
    """The consumer has no handler for the event's routing key (poison message)."""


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
    """Where a failed message goes next: retry level n = previous count + 1, or the DLQ
    once `max_attempts` retries have been used up."""
    count = retry_count(headers)
    if count >= max_attempts:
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
    consumer's transaction and must not commit. Retry TTLs live on the pre-declared retry
    queues; `retry_delays` documents them and bounds `max_attempts`.
    """

    def __init__(
        self,
        service: str,
        session_factory: async_sessionmaker[AsyncSession],
        handlers: dict[str, Handler],
        *,
        amqp_url: str,
        retry_delays: tuple[float, ...] = (1, 2, 4, 8, 16),
        max_attempts: int = 5,
        gap_timeout: timedelta = timedelta(minutes=10),
        timeout: float = 5.0,
    ) -> None:
        if max_attempts > len(retry_delays):
            raise ValueError("max_attempts exceeds the number of retry levels")
        self._service = service
        self._sf = session_factory
        self._handlers = dict(handlers)
        self._url = amqp_url
        self._delays = retry_delays
        self._max_attempts = max_attempts
        self._gap_timeout = gap_timeout
        self._timeout = timeout
        self._queue = events_queue(service)
        self._publisher = RetryPublisher(amqp_url, timeout=timeout)
        self._failures = 0
        self._sweep_interval = max(0.1, min(60.0, gap_timeout.total_seconds() / 2))

    # ---- per-message processing -------------------------------------------------------

    @contextmanager
    def _span(self, name: str, headers: Mapping[str, Any], message_id: str) -> Iterator[Any]:
        ctx = propagate.extract(headers, getter=_GETTER)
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

    async def handle(self, message: AbstractIncomingMessage) -> None:
        """Process one delivery and settle it (ack only after commit or confirmed republish)."""
        headers: dict[str, Any] = dict(message.headers or {})
        message_id = message.message_id or ""
        with self._span(f"{self._queue} process", headers, message_id) as span:
            try:
                envelope = registry.parse_envelope(message.body)
                key = registry.routing_key(envelope.type, envelope.version)
                handler = self._handlers.get(key)
                if handler is None:
                    raise NoHandlerError(f"no handler for {key}")
            # JSON/Unicode errors, UnknownEventError, ValidationError, NoHandlerError (all
            # ValueError); TypeError for structurally odd JSON such as a list as "type".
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
            span.set_attribute("shopflow.event.type", key)
            try:
                await self._apply(envelope, handler, message.body, headers)
            except Exception as exc:  # noqa: BLE001 - handler or database failure: retry
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, failure_reason(exc)))
                await self._retry_or_dead_letter(message, headers, exc)
                await message.ack()
                return
            await message.ack()

    async def _apply(
        self,
        envelope: EventEnvelope[Any],
        handler: Handler,
        body: bytes,
        headers: Mapping[str, Any],
    ) -> None:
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
                return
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
                case Process():
                    await handler(session, envelope)
                    last = await self._drain_parked(session, p, a, seq)
                    await session.execute(_SET_POSITION, {**ids, "s": last})

    async def _drain_parked(self, session: AsyncSession, p: str, a: UUID, last: int) -> int:
        """Apply parked successors last+1, last+2, ... in the current transaction."""
        while True:
            row = (await session.execute(_NEXT_PARKED, {"p": p, "a": a, "s": last + 1})).first()
            if row is None:
                return last
            envelope = registry.parse_envelope(row.body)
            key = registry.routing_key(envelope.type, envelope.version)
            handler = self._handlers.get(key)
            if handler is None:
                raise NoHandlerError(f"no handler for parked {key}")
            with self._span(f"{self._queue} process parked", row.headers, str(row.message_id)):
                await handler(session, envelope)
            await session.execute(_MARK_PROCESSED, {"m": row.message_id})
            log.info("consumer_parked_applied", message_id=str(row.message_id), seq=last + 1)
            last += 1

    async def _retry_or_dead_letter(
        self, message: AbstractIncomingMessage, headers: dict[str, Any], exc: Exception
    ) -> None:
        decision = retry_decision(headers, self._service, max_attempts=self._max_attempts)
        reason = failure_reason(exc)
        if isinstance(decision, DeadLetter):
            log.error(
                "consumer_attempts_exhausted",
                service=self._service,
                message_id=message.message_id,
                reason=reason,
                exc_info=exc,
            )
            await self._dead_letter(
                message.body, headers, message.message_id, message.content_type, reason
            )
            return
        log.warning(
            "consumer_handler_failed",
            service=self._service,
            message_id=message.message_id,
            retry=decision.retry_count,
            delay_s=self._delays[decision.retry_count - 1],
            exc_info=exc,
        )
        await self._publisher.publish(
            decision.routing_key,
            message.body,
            {**headers, RETRY_COUNT_HEADER: decision.retry_count},
            message_id=message.message_id,
            content_type=message.content_type,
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

    # ---- gap sweeper ------------------------------------------------------------------

    async def sweep_gaps(self) -> int:
        """Move parked events older than gap_timeout to the DLQ (reason "gap").

        Per aggregate, the consumer_position row lock serializes this with the consumer
        (and with sweepers in other replicas). Rows are deleted only after their DLQ
        publish is confirmed. Returns the number of events moved.
        """
        params = {"age": self._gap_timeout}
        async with self._sf() as session:
            groups = (await session.execute(_GAP_GROUPS, params)).all()
        moved = 0
        for producer, aggregate_id in groups:
            ids = {"p": producer, "a": aggregate_id}
            async with self._sf() as session, session.begin():
                await session.execute(_LOCK_POSITION, ids)
                rows = (await session.execute(_GAP_ROWS, {**ids, **params})).all()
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
            moved += len(rows)
        return moved

    async def _sweep_loop(self) -> None:
        while True:
            await asyncio.sleep(self._sweep_interval)
            try:
                await self.sweep_gaps()
            except Exception:  # noqa: BLE001 - DB/broker hiccup: try again next round
                log.warning("consumer_gap_sweep_failed", service=self._service, exc_info=True)

    # ---- main loop --------------------------------------------------------------------

    async def _consume(self) -> None:
        conn: AbstractConnection = await aio_pika.connect(self._url, timeout=self._timeout)
        try:
            channel = await conn.channel(publisher_confirms=False)
            await channel.set_qos(prefetch_count=1)
            queue = await channel.get_queue(self._queue, ensure=True)  # passive declare
            log.info("consumer_started", service=self._service, queue=self._queue)
            try:  # the gauge reflects the real DLQ size from startup, not from the first failure
                await self._publisher.refresh_dlq_gauge(self._service)
            except Exception:  # noqa: BLE001
                log.warning("dlq_gauge_refresh_failed", service=self._service, exc_info=True)
            async with queue.iterator() as messages:
                async for message in messages:
                    await self.handle(message)
                    self._failures = 0
        finally:
            try:
                await asyncio.wait_for(conn.close(), timeout=2)
            except Exception:  # noqa: BLE001 - connection may already be dead
                pass

    async def run(self) -> None:
        """Consume until cancelled; reconnects after broker restarts, backs off on errors."""
        sweeper = asyncio.create_task(self._sweep_loop())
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
            sweeper.cancel()
            await asyncio.gather(sweeper, return_exceptions=True)
            await asyncio.shield(self.close())

    async def close(self) -> None:
        await self._publisher.close()
