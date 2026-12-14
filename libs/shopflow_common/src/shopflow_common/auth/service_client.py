"""OAuth2 client-credentials token acquisition with caching and singleflight."""

import asyncio
import time
from collections.abc import Sequence
from typing import Any

import httpx
import jwt

REFRESH_MARGIN = 60.0


class ServiceTokenClient:
    def __init__(
        self,
        token_url: str,
        client_id: str,
        client_secret: str,
        scopes: Sequence[str],
        *,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._url = token_url
        self._client_id = client_id
        self._secret = client_secret
        self._scope = " ".join(scopes)
        self._http = http_client or httpx.AsyncClient(timeout=5.0)
        self._token: str | None = None
        self._refresh_at = 0.0  # wall-clock epoch seconds
        self._lock = asyncio.Lock()

    def invalidate(self) -> None:
        self._token = None
        self._refresh_at = 0.0

    def _valid(self) -> bool:
        return self._token is not None and time.time() < self._refresh_at

    async def token(self) -> str:
        if self._valid():
            return str(self._token)
        async with self._lock:
            if not self._valid():
                await self._fetch()
        return str(self._token)

    async def _fetch(self) -> None:
        resp = await self._http.post(
            self._url,
            data={
                "grant_type": "client_credentials",
                "client_id": self._client_id,
                "client_secret": self._secret,
                "scope": self._scope,
            },
        )
        resp.raise_for_status()
        body: dict[str, Any] = resp.json()
        token = str(body["access_token"])
        now = time.time()
        if "expires_in" in body:
            exp = now + float(body["expires_in"])
        else:
            exp = float(jwt.decode(token, options={"verify_signature": False})["exp"])
        self._token = token
        self._refresh_at = exp - REFRESH_MARGIN
