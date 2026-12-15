"""Outbox relay: leader-elected, strictly ordered per sink, at-least-once delivery.

A service may publish to several sinks (payments: AMQP events AND signed webhooks to orders).
Each sink is an independent lane: its own `WHERE sink = :sink ORDER BY id` stream, its own
advisory-lock leader, its own backoff and its own loop. A sink that is down (the broker, the
webhook receiver) therefore never holds back rows of another sink.

That loses no ordering guarantee: `aggregate_seq` is counted per (aggregate_id, sink) by
`add_event`, and every receiver reads exactly one sink's stream (AMQP consumers track their
position per (producer, aggregate); the webhook receiver deduplicates by callback id), so
nothing depends on the relative order of two sinks' rows.

Upgrade note: the per-sink lanes changed the leader lock keys (0889081): one lock per service
(`lock_key("payments")`) became one per lane (`lock_key("payments:amqp")`,
`lock_key("payments:webhook")`; likewise orders and catalog). During a rolling upgrade an old
relay and a new one therefore hold different locks and may both publish for a short while.
That is safe: delivery is at-least-once anyway, and consumers absorb the duplicates (inbox
dedup by message id, parking by aggregate_seq, `processed_callbacks` for webhooks).

A row whose `sink` has no lane in this relay is never sent. It still counts in the backlog
gauge, and the relay logs `outbox_rows_without_sink` once per such sink name.
"""

import asyncio
import hashlib
from typing import Any

import structlog
from opentelemetry import context as otel_context
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

from shopflow_common import metrics
from shopflow_common.outbox.models import OutboxRow
from shopflow_common.outbox.sinks import PermanentDeliveryError, Sink
from shopflow_common.telemetry import stored_context, untraced

log = structlog.get_logger()

MAX_BACKOFF = 5.0

_SELECT = text(
    "SELECT id, message_id, aggregate_id, aggregate_seq, routing_key, body, headers, sink, "
    "created_at FROM outbox WHERE published_at IS NULL AND sink = :sink ORDER BY id LIMIT :limit"
)
_MARK = text("UPDATE outbox SET published_at = now(), failed = :failed WHERE id = :id")
# Per sink; summed, the outbox_backlog{service} gauge stays service-wide (all sinks). Per sink
# so that rows for a sink this relay has no lane for are noticed.
_BACKLOG = text("SELECT sink, count(*) FROM outbox WHERE published_at IS NULL GROUP BY sink")


def lock_key(name: str) -> int:
    """Stable signed 64-bit advisory lock key for a name (a lane uses "service:sink")."""
    return int.from_bytes(hashlib.sha256(name.encode()).digest()[:8], "big", signed=True)


def backoff_delay(failures: int, base: float = 0.2) -> float:
    """Exponential backoff for the n-th consecutive failure, capped at MAX_BACKOFF."""
    if failures <= 0:
        return 0.0
    return float(min(MAX_BACKOFF, base * 2 ** (failures - 1)))


async def deliver(sink: Sink, row: OutboxRow) -> None:
    """Send the row inside the trace context stored with it (`add_event` captured it).

    The relay runs outside any request, so without this the instrumented publish (aio-pika)
    or webhook POST (httpx) would start a new root trace and overwrite the stored
    traceparent: consumers and callback receivers would no longer join the trace of the
    request that caused the event. A row without trace headers is sent as a fresh root.
    """
    token = otel_context.attach(stored_context(row.headers))
    try:
        await sink.send(row)
    finally:
        otel_context.detach(token)


class _Lane:
    """One sink's stream: leader lock, ordered batches, backoff."""

    def __init__(
        self,
        name: str,
        sink: Sink,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        service: str,
        batch: int,
        poll_interval: float,
        known_sinks: frozenset[str],
        warned_sinks: set[str],
    ) -> None:
        self.name = name
        self._sink = sink
        self._sf = session_factory
        self._service = service
        self._batch = batch
        self._poll = poll_interval
        self._known = known_sinks
        # Shared by all lanes of one relay: each unroutable sink name is reported once.
        self._warned = warned_sinks
        self._key = lock_key(f"{service}:{name}")
        self._lock_conn: AsyncConnection | None = None
        self._failures = 0

    @property
    def is_leader(self) -> bool:
        return self._lock_conn is not None

    async def _engine(self) -> AsyncEngine:
        bind: Any = self._sf.kw["bind"]
        return bind  # type: ignore[no-any-return]

    async def _ensure_leader(self) -> bool:
        """Keep the dedicated lock connection alive, or (re)acquire leadership."""
        if self._lock_conn is not None:
            try:
                await self._lock_conn.execute(text("SELECT 1"))
                return True
            except Exception:  # noqa: BLE001
                log.warning("outbox_leadership_lost", service=self._service, sink=self.name)
                await self._drop_lock_conn()
        conn = await (await self._engine()).connect()
        try:
            conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            got = (
                await conn.execute(text("SELECT pg_try_advisory_lock(:k)"), {"k": self._key})
            ).scalar_one()
        except Exception:
            await conn.invalidate()
            await conn.close()
            raise
        if not got:
            await conn.close()
            return False
        self._lock_conn = conn
        log.info("outbox_leadership_acquired", service=self._service, sink=self.name)
        return True

    async def _drop_lock_conn(self) -> None:
        conn, self._lock_conn = self._lock_conn, None
        if conn is not None:
            # Session-level lock: drop the DBAPI connection so the lock cannot leak via the pool.
            try:
                await conn.invalidate()
                await conn.close()
            except Exception:  # noqa: BLE001
                pass

    async def close(self) -> None:
        conn = self._lock_conn
        if conn is not None:
            try:
                await conn.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": self._key})
            except Exception:  # noqa: BLE001
                pass
        await self._drop_lock_conn()

    def _report_unroutable(self, pending: dict[str, int]) -> None:
        for sink in sorted(pending.keys() - self._known - self._warned):
            self._warned.add(sink)
            log.warning(
                "outbox_rows_without_sink",
                service=self._service,
                sink=sink,
                rows=pending[sink],
                known_sinks=sorted(self._known),
            )

    async def run_once(self) -> int:
        """Publish one batch of this sink's rows if leader. Returns the number published."""
        # Polling and bookkeeping are untraced (an idle relay polls 5x/s); each send runs
        # under its row's stored context in deliver(), which does not inherit this.
        with untraced():
            try:
                if not await self._ensure_leader():
                    return 0
            except Exception:  # noqa: BLE001
                log.exception("outbox_leader_check_failed", service=self._service, sink=self.name)
                self._failures += 1
                return 0
            published = 0
            async with self._sf() as session:
                pending = {sink: n for sink, n in (await session.execute(_BACKLOG)).all()}
                metrics.OUTBOX_BACKLOG.labels(service=self._service).set(sum(pending.values()))
                self._report_unroutable(pending)
                rows = (
                    (await session.execute(_SELECT, {"sink": self.name, "limit": self._batch}))
                    .mappings()
                    .all()
                )
                await session.rollback()
                for r in rows:
                    row = OutboxRow(**r)
                    try:
                        await deliver(self._sink, row)
                        failed = False
                    except PermanentDeliveryError:
                        log.error(
                            "outbox_permanent_failure", id=row.id, sink=row.sink, exc_info=True
                        )
                        failed = True
                    except Exception:  # noqa: BLE001 - transient: stop this lane, keep order
                        self._failures += 1
                        log.warning("outbox_send_failed", id=row.id, sink=row.sink, exc_info=True)
                        break
                    await session.execute(_MARK, {"id": row.id, "failed": failed})
                    await session.commit()
                    self._failures = 0
                    published += 1
            return published

    async def run(self) -> None:
        """Loop until cancelled. Errors in one iteration never kill the loop."""
        try:
            while True:
                try:
                    n = await self.run_once()
                except Exception as exc:  # noqa: BLE001 - CancelledError is not an Exception
                    self._failures += 1
                    log.error(
                        "outbox_iteration_failed",
                        service=self._service,
                        sink=self.name,
                        exc_info=True,
                    )
                    if isinstance(exc, DBAPIError | OSError):
                        # Possibly a dead connection: release leadership so it is re-acquired.
                        await self._drop_lock_conn()
                    await asyncio.sleep(backoff_delay(self._failures))
                    continue
                if self._failures:
                    await asyncio.sleep(backoff_delay(self._failures))
                elif n == 0:
                    await asyncio.sleep(self._poll)
        finally:
            await asyncio.shield(self.close())


class OutboxRelay:
    """Relays a service's outbox to its sinks, one independent lane per sink."""

    def __init__(
        self,
        sinks: dict[str, Sink],
        session_factory: async_sessionmaker[AsyncSession],
        *,
        service: str,
        batch: int = 100,
        poll_interval: float = 0.2,
    ) -> None:
        if not sinks:
            raise ValueError("OutboxRelay needs at least one sink")
        known, warned = frozenset(sinks), set[str]()
        self._lanes = [
            _Lane(
                name,
                sink,
                session_factory,
                service=service,
                batch=batch,
                poll_interval=poll_interval,
                known_sinks=known,
                warned_sinks=warned,
            )
            for name, sink in sinks.items()
        ]

    @property
    def is_leader(self) -> bool:
        """True when this relay leads at least one sink lane."""
        return any(lane.is_leader for lane in self._lanes)

    async def close(self) -> None:
        for lane in self._lanes:
            await lane.close()

    async def run_once(self) -> int:
        """One batch per sink lane (each lane stops only at its OWN transient failure).

        Returns the number of rows published across all sinks.
        """
        return sum([await lane.run_once() for lane in self._lanes])

    async def run(self) -> None:
        """Run every lane's loop concurrently until cancelled: a sink that is down or slow
        never delays another sink's rows."""
        tasks = [
            asyncio.create_task(lane.run(), name=f"outbox-{lane.name}") for lane in self._lanes
        ]
        try:
            await asyncio.gather(*tasks)
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
