"""DLQ tooling: inspect, replay and purge `<service>.dlq`, plus an admin router.

Reading is non-destructive: messages are fetched with basic.get and then nacked with
requeue, so they stay in the queue in their original order. Replay republishes a message
to shopflow.retry with routing key `<service>.events` (which only routes to that
service's own queue) without the retry/death headers, waits for the publisher confirm
and only then acks the DLQ copy. Replaying is always safe: the consumer's inbox
deduplicates messages that were already processed.
"""

import asyncio
import json
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage, AbstractQueue
from aiormq.abc import DeliveredMessage
from fastapi import APIRouter, Depends, HTTPException

from shopflow_common import metrics
from shopflow_common.messaging.consumer import (
    DEATH_REASON_HEADER,
    FAILED_AT_HEADER,
    RETRY_COUNT_HEADER,
    jsonable,
)
from shopflow_common.messaging.topology import (
    RETRY_EXCHANGE,
    UnroutableError,
    dlq_queue,
    events_queue,
)

DEFAULT_LIMIT = 10_000
TIMEOUT = 10.0
_STRIPPED = {RETRY_COUNT_HEADER, DEATH_REASON_HEADER, FAILED_AT_HEADER, "x-death"}
_STRIPPED_PREFIXES = ("x-first-death-", "x-last-death-")


@dataclass(frozen=True)
class DlqMessage:
    message_id: str
    headers: dict[str, Any]
    body: bytes
    content_type: str | None = None

    def to_dict(self) -> dict[str, Any]:
        body: Any
        try:
            body = json.loads(self.body)
        except ValueError:
            body = self.body.decode("utf-8", "replace")
        return {
            "message_id": self.message_id,
            "reason": jsonable(self.headers.get(DEATH_REASON_HEADER)),
            "failed_at": jsonable(self.headers.get(FAILED_AT_HEADER)),
            "retry_count": jsonable(self.headers.get(RETRY_COUNT_HEADER)),
            "headers": jsonable(self.headers),
            "body": body,
        }


def replay_headers(headers: Mapping[str, Any]) -> dict[str, Any]:
    """Headers for a replayed message: retry counter and death bookkeeping removed."""
    return {
        k: v
        for k, v in headers.items()
        if k not in _STRIPPED and not k.startswith(_STRIPPED_PREFIXES)
    }


def _to_message(m: AbstractIncomingMessage) -> DlqMessage:
    return DlqMessage(
        message_id=m.message_id or "",
        headers=dict(m.headers or {}),
        body=m.body,
        content_type=m.content_type,
    )


def _set_gauge(service: str, count: int) -> None:
    metrics.DLQ_MESSAGES.labels(queue=dlq_queue(service)).set(count)


@asynccontextmanager
async def _dlq(amqp_url: str, service: str) -> AsyncIterator[tuple[AbstractChannel, AbstractQueue]]:
    conn = await aio_pika.connect(amqp_url, timeout=TIMEOUT)
    try:
        channel = await conn.channel(publisher_confirms=True)
        queue = await channel.get_queue(dlq_queue(service), ensure=True)  # passive
        yield channel, queue
    finally:
        # Anything still unacked is requeued by the broker when the connection closes.
        try:
            await asyncio.wait_for(conn.close(), timeout=2)
        except Exception:  # noqa: BLE001
            pass


async def _fetch_all(queue: AbstractQueue, limit: int) -> list[AbstractIncomingMessage]:
    got: list[AbstractIncomingMessage] = []
    while len(got) < limit:
        m = await queue.get(no_ack=False, fail=False, timeout=TIMEOUT)
        if m is None:
            break
        got.append(m)
    return got


async def _requeue(messages: list[AbstractIncomingMessage]) -> None:
    for m in messages:
        await m.nack(requeue=True)


async def list_messages(
    amqp_url: str, service: str, *, limit: int = DEFAULT_LIMIT
) -> list[DlqMessage]:
    """Snapshot of the DLQ (up to `limit` messages); nothing is consumed."""
    async with _dlq(amqp_url, service) as (_, queue):
        fetched = await _fetch_all(queue, limit)
        result = [_to_message(m) for m in fetched]
        await _requeue(fetched)
    if len(fetched) < limit:
        _set_gauge(service, len(fetched))
    return result


async def get_message(amqp_url: str, service: str, message_id: str) -> DlqMessage | None:
    for m in await list_messages(amqp_url, service):
        if m.message_id == message_id:
            return m
    return None


async def replay(
    amqp_url: str, service: str, message_id: str | None, *, limit: int = DEFAULT_LIMIT
) -> int:
    """Replay one message by id, or all of them (message_id=None). Returns the count."""
    async with _dlq(amqp_url, service) as (channel, queue):
        exchange = await channel.get_exchange(RETRY_EXCHANGE, ensure=True)
        fetched = await _fetch_all(queue, limit)
        keep: list[AbstractIncomingMessage] = []
        replayed = 0
        for m in fetched:
            if message_id is not None and m.message_id != message_id:
                keep.append(m)
                continue
            result = await exchange.publish(
                aio_pika.Message(
                    body=m.body,
                    headers=replay_headers(m.headers or {}),
                    message_id=m.message_id,
                    content_type=m.content_type,
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key=events_queue(service),
                mandatory=True,
                timeout=TIMEOUT,
            )
            if isinstance(result, DeliveredMessage):
                raise UnroutableError(f"{events_queue(service)} is not bound to {RETRY_EXCHANGE}")
            await m.ack()  # only after the publisher confirm
            replayed += 1
        await _requeue(keep)
    _set_gauge(service, len(keep))
    return replayed


async def purge(
    amqp_url: str, service: str, message_id: str | None, *, limit: int = DEFAULT_LIMIT
) -> int:
    """Delete one message by id, or all of them (message_id=None). Returns the count."""
    async with _dlq(amqp_url, service) as (_, queue):
        if message_id is None:
            ok = await queue.purge(timeout=TIMEOUT)
            _set_gauge(service, 0)
            return int(ok.message_count or 0)
        fetched = await _fetch_all(queue, limit)
        keep: list[AbstractIncomingMessage] = []
        purged = 0
        for m in fetched:
            if m.message_id == message_id:
                await m.ack()
                purged += 1
            else:
                keep.append(m)
        await _requeue(keep)
    _set_gauge(service, len(keep))
    return purged


def dlq_router(service: str, amqp_url: str, auth_dependency: Callable[..., Any]) -> APIRouter:
    """Admin endpoints for `<service>.dlq`. `auth_dependency` guards every route (the
    services pass a dependency that requires scope `admin:dlq`)."""
    router = APIRouter(prefix="/admin/dlq", tags=["admin"], dependencies=[Depends(auth_dependency)])

    @router.get("")
    async def list_dlq() -> list[dict[str, Any]]:
        return [m.to_dict() for m in await list_messages(amqp_url, service)]

    @router.post("/replay-all")
    async def replay_all() -> dict[str, int]:
        return {"replayed": await replay(amqp_url, service, None)}

    @router.get("/{message_id}")
    async def show(message_id: str) -> dict[str, Any]:
        m = await get_message(amqp_url, service, message_id)
        if m is None:
            raise HTTPException(status_code=404, detail="message not in DLQ")
        return m.to_dict()

    @router.post("/{message_id}/replay")
    async def replay_one(message_id: str) -> dict[str, int]:
        n = await replay(amqp_url, service, message_id)
        if n == 0:
            raise HTTPException(status_code=404, detail="message not in DLQ")
        return {"replayed": n}

    @router.delete("/{message_id}")
    async def delete(message_id: str) -> dict[str, int]:
        n = await purge(amqp_url, service, message_id)
        if n == 0:
            raise HTTPException(status_code=404, detail="message not in DLQ")
        return {"purged": n}

    return router
