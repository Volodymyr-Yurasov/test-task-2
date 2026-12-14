"""Gateway error responses and their exception handlers."""

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from gateway.domain.breaker import CircuitOpen
from gateway.metrics import UPSTREAM_FAILFAST


class RateLimited(Exception):
    def __init__(self, bucket: str, retry_after: int) -> None:
        super().__init__(bucket)
        self.bucket = bucket
        self.retry_after = retry_after


def upstream_unavailable(name: str, retry_after: int | None = None) -> JSONResponse:
    headers = {"Retry-After": str(retry_after)} if retry_after is not None else None
    return JSONResponse(
        {"error": "upstream_unavailable", "upstream": name}, status_code=503, headers=headers
    )


def install_error_handlers(app: FastAPI) -> None:
    async def on_rate_limited(_: Request, exc: Exception) -> JSONResponse:
        assert isinstance(exc, RateLimited)
        return JSONResponse(
            {"error": "rate_limited", "bucket": exc.bucket, "retry_after": exc.retry_after},
            status_code=429,
            headers={"Retry-After": str(exc.retry_after), "X-RateLimit-Remaining": "0"},
        )

    async def on_circuit_open(_: Request, exc: Exception) -> JSONResponse:
        assert isinstance(exc, CircuitOpen)
        UPSTREAM_FAILFAST.labels(exc.upstream).inc()
        return upstream_unavailable(exc.upstream, exc.retry_after)

    app.add_exception_handler(RateLimited, on_rate_limited)
    app.add_exception_handler(CircuitOpen, on_circuit_open)
