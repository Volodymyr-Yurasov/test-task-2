import socket

from testcontainers.community.rabbitmq import RabbitMqContainer

EXCHANGE = "shopflow.events"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class Rabbit:
    """RabbitMQ container bound to a fixed host port so the URL survives restarts."""

    def __init__(self) -> None:
        self.port = _free_port()
        self.container = RabbitMqContainer("rabbitmq:3.13").with_bind_ports(5672, self.port)

    @property
    def url(self) -> str:
        return f"amqp://guest:guest@127.0.0.1:{self.port}/"


RETRY_EXCHANGE = "shopflow.retry"
RETRY_LEVELS = 5


async def declare_consumer_topology(
    url: str, service: str, keys: list[str], *, ttl_base_ms: int = 50
) -> None:
    """Test-only (admin/guest, non-passive) mirror of gen_keys.consumer_topology().

    Retry TTLs are shrunk to ttl_base_ms * 2**(n-1) so retry tests stay fast.
    """
    import aio_pika

    conn = await aio_pika.connect(url)
    try:
        ch = await conn.channel()
        events_ex = await ch.declare_exchange(EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True)
        retry_ex = await ch.declare_exchange(
            RETRY_EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True
        )
        events = await ch.declare_queue(
            f"{service}.events", durable=True, arguments={"x-single-active-consumer": True}
        )
        for key in keys:
            await events.bind(events_ex, routing_key=key)
        await events.bind(retry_ex, routing_key=f"{service}.events")
        for n in range(1, RETRY_LEVELS + 1):
            q = await ch.declare_queue(
                f"{service}.retry.{n}",
                durable=True,
                arguments={
                    "x-message-ttl": ttl_base_ms * 2 ** (n - 1),
                    "x-dead-letter-exchange": RETRY_EXCHANGE,
                    "x-dead-letter-routing-key": f"{service}.events",
                },
            )
            await q.bind(retry_ex, routing_key=q.name)
        dlq = await ch.declare_queue(f"{service}.dlq", durable=True)
        await dlq.bind(retry_ex, routing_key=dlq.name)
    finally:
        await conn.close()


async def delete_consumer_topology(url: str, service: str) -> None:
    import aio_pika

    conn = await aio_pika.connect(url)
    try:
        ch = await conn.channel()
        names = [f"{service}.events", f"{service}.dlq"]
        names += [f"{service}.retry.{n}" for n in range(1, RETRY_LEVELS + 1)]
        for name in names:
            await ch.queue_delete(name)
    finally:
        await conn.close()
