"""Upstream services: an HTTP client (plus an optional service-token client) and a breaker."""

from dataclasses import dataclass

import httpx

from gateway.domain.breaker import CircuitBreaker


@dataclass
class Upstream:
    name: str
    client: httpx.AsyncClient  # no auth of its own: the caller's token is forwarded
    breaker: CircuitBreaker
    service_client: httpx.AsyncClient | None = None  # bearer = gateway service token

    def svc(self) -> httpx.AsyncClient:
        if self.service_client is None:
            raise RuntimeError(f"upstream {self.name!r} has no service-token client")
        return self.service_client

    async def aclose(self) -> None:
        await self.client.aclose()
        if self.service_client is not None:
            await self.service_client.aclose()
