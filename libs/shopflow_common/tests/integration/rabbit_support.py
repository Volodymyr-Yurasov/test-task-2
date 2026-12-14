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
