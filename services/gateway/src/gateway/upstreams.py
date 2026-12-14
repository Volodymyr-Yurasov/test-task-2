"""Upstream services: an HTTP client, its circuit breaker and (optionally) service tokens."""

from dataclasses import dataclass

import httpx
from shopflow_common.auth import ServiceTokenClient

from gateway.domain.breaker import CircuitBreaker


@dataclass
class Upstream:
    name: str
    # No auth of its own: proxied calls forward the caller's token; aggregation calls
    # attach the gateway's service token explicitly (fetched OUTSIDE the breaker).
    client: httpx.AsyncClient
    breaker: CircuitBreaker
    tokens: ServiceTokenClient | None = None

    def token_client(self) -> ServiceTokenClient:
        if self.tokens is None:
            raise RuntimeError(f"upstream {self.name!r} has no service-token client")
        return self.tokens

    async def aclose(self) -> None:
        await self.client.aclose()
