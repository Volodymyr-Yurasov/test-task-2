"""Webhook sink: signed HTTP POST of the stored envelope to another service."""

import json
import random
import time
from collections.abc import Callable

import httpx
import structlog

from shopflow_common.auth.service_client import ServiceTokenClient
from shopflow_common.http import hmac
from shopflow_common.outbox.models import OutboxRow
from shopflow_common.outbox.sinks import PermanentDeliveryError

log = structlog.get_logger()


class _Unauthorized(Exception):
    pass


class WebhookSink:
    """POSTs the envelope with X-Signature/X-Timestamp (HMAC) and a bearer service token.

    2xx = delivered. 4xx other than 429 raises PermanentDeliveryError (the relay marks the row
    failed and moves on). 429, 5xx and connection errors raise ordinary exceptions (transient,
    retried with backoff). A 401 first invalidates the cached token and retries once; if it
    persists it is treated as transient (the receiver may not have the JWKS yet), because
    dropping a payment callback is worse than retrying.
    `duplicate_rate` is a callable so chaos can change it at runtime: with that probability the
    byte-identical request is sent a second time after a successful delivery.
    """

    def __init__(
        self,
        url: str,
        hmac_key: bytes,
        token_client: ServiceTokenClient,
        *,
        duplicate_rate: Callable[[], float] = lambda: 0.0,
        timeout: float = 5.0,
        transport: httpx.AsyncBaseTransport | None = None,
        rng: random.Random | None = None,
    ) -> None:
        self._url = url
        self._key = hmac_key
        self._tokens = token_client
        self._duplicate_rate = duplicate_rate
        self._rng = rng or random.Random()
        self._http = httpx.AsyncClient(timeout=timeout, transport=transport)

    async def _post(self, row: OutboxRow, body: bytes) -> httpx.Response:
        ts = int(time.time())
        headers = {
            **row.headers,
            "Content-Type": "application/json",
            hmac.SIGNATURE_HEADER: hmac.sign(body, ts, self._key),
            hmac.TIMESTAMP_HEADER: str(ts),
            "Authorization": f"Bearer {await self._tokens.token()}",
        }
        return await self._http.post(self._url, content=body, headers=headers)

    async def send(self, row: OutboxRow) -> None:
        body = json.dumps(row.body, separators=(",", ":")).encode()
        resp = await self._post(row, body)
        if resp.status_code == 401:
            self._tokens.invalidate()
            resp = await self._post(row, body)
            if resp.status_code == 401:
                raise _Unauthorized(f"webhook {self._url} rejected the service token")
        if 200 <= resp.status_code < 300:
            if self._rng.random() < self._duplicate_rate():
                try:
                    await self._post(row, body)  # chaos: same message_id delivered twice
                except httpx.HTTPError:
                    log.warning("webhook_duplicate_failed", message_id=str(row.message_id))
            return
        if 400 <= resp.status_code < 500 and resp.status_code != 429:
            raise PermanentDeliveryError(f"webhook rejected with {resp.status_code}")
        raise httpx.HTTPStatusError(
            f"webhook returned {resp.status_code}", request=resp.request, response=resp
        )

    async def close(self) -> None:
        await self._http.aclose()
