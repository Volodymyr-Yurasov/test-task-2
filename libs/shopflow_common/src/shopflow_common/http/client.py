"""httpx client factory for service-to-service calls (trace headers come from instrumentation)."""

from collections.abc import AsyncGenerator

import httpx

from shopflow_common.auth.service_client import ServiceTokenClient


class ServiceTokenAuth(httpx.Auth):
    """Adds a bearer token; on 401 invalidates it and retries once with a fresh one."""

    def __init__(self, token_client: ServiceTokenClient) -> None:
        self._tokens = token_client

    async def async_auth_flow(
        self, request: httpx.Request
    ) -> AsyncGenerator[httpx.Request, httpx.Response]:
        request.headers["Authorization"] = f"Bearer {await self._tokens.token()}"
        response = yield request
        if response.status_code == 401:
            self._tokens.invalidate()
            request.headers["Authorization"] = f"Bearer {await self._tokens.token()}"
            yield request


def make_client(
    base_url: str,
    token_client: ServiceTokenClient | None,
    *,
    timeout: float = 5.0,
    transport: httpx.AsyncBaseTransport | None = None,
) -> httpx.AsyncClient:
    auth = ServiceTokenAuth(token_client) if token_client is not None else None
    return httpx.AsyncClient(base_url=base_url, timeout=timeout, auth=auth, transport=transport)
