"""Delivery sinks for the outbox relay."""

import asyncio
import json
from typing import Protocol

import aio_pika
import structlog
from aio_pika.abc import (
    AbstractChannel,
    AbstractExchange,
    AbstractRobustConnection,
)
from aiormq.abc import DeliveredMessage

from shopflow_common import metrics
from shopflow_common.outbox.models import OutboxRow

log = structlog.get_logger()


class PermanentDeliveryError(Exception):
    """The sink will never accept this row; the relay marks it failed and moves on."""


class Sink(Protocol):
    async def send(self, row: OutboxRow) -> None:
        """Deliver the row. Return only once delivery is confirmed; raise otherwise."""
        ...


class AmqpSink:
    """Publishes to a RabbitMQ topic exchange with publisher confirms.

    The exchange is declared passively: service users have no configure permission on
    shopflow.* exchanges. Any failure drops the connection so the next send reconnects
    from scratch (also after a broker restart); every step is bounded by `timeout`.
    """

    def __init__(
        self,
        amqp_url: str,
        exchange: str = "shopflow.events",
        *,
        timeout: float = 5.0,
        service: str = "unknown",
    ) -> None:
        self._service = service
        self._url = amqp_url
        self._exchange_name = exchange
        self._timeout = timeout
        self._connection: AbstractRobustConnection | None = None
        self._channel: AbstractChannel | None = None
        self._exchange: AbstractExchange | None = None
        self._lock = asyncio.Lock()

    async def _ensure(self) -> AbstractExchange:
        if (
            self._exchange is not None
            and self._channel is not None
            and not self._channel.is_closed
            and self._connection is not None
            and not self._connection.is_closed
        ):
            return self._exchange
        await self.close()
        self._connection = await aio_pika.connect(self._url, timeout=self._timeout)  # type: ignore[assignment]
        assert self._connection is not None
        self._channel = await self._connection.channel(publisher_confirms=True)
        self._exchange = await self._channel.get_exchange(self._exchange_name, ensure=True)
        return self._exchange

    async def send(self, row: OutboxRow) -> None:
        async with self._lock:
            try:
                await asyncio.wait_for(self._publish(row), timeout=self._timeout * 3)
            except BaseException:
                await self.close()
                raise

    async def _publish(self, row: OutboxRow) -> None:
        exchange = await self._ensure()
        message = aio_pika.Message(
            body=json.dumps(row.body).encode(),
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=str(row.message_id),
            headers=dict(row.headers),
        )
        # With publisher confirms, publish() returns only after the broker's ack. With
        # mandatory=True an unroutable message is returned (basic.return) and still acked;
        # aio-pika then returns the DeliveredMessage instead of an ack frame. That is not a
        # delivery failure: nobody subscribes to this event type (yet), so it is counted and
        # the row is marked published.
        result = await exchange.publish(
            message, routing_key=row.routing_key, mandatory=True, timeout=self._timeout
        )
        if isinstance(result, DeliveredMessage):
            log.warning(
                "outbox_unroutable", routing_key=row.routing_key, message_id=str(row.message_id)
            )
            metrics.OUTBOX_UNROUTABLE.labels(
                service=self._service, routing_key=row.routing_key
            ).inc()

    async def close(self) -> None:
        conn, self._connection, self._channel, self._exchange = self._connection, None, None, None
        if conn is not None:
            try:
                await asyncio.wait_for(conn.close(), timeout=2)
            except Exception:  # noqa: BLE001 - connection may already be dead
                pass
