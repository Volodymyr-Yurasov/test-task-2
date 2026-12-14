"""Per-upstream circuit breaker kept in each replica's memory.

closed    -> calls pass; ``failure_threshold`` CONSECUTIVE failures open the circuit.
open      -> calls fail fast with ``CircuitOpen`` until ``reset_timeout`` has elapsed.
half_open -> up to ``half_open_max`` concurrent probes pass; a probe success closes the
             circuit, a probe failure re-opens it (and restarts the timer).

A failure is a connection error, a timeout or a 5xx response. A 4xx is the upstream
working correctly, so it counts as a success. Any other exception (a bug, a cancellation)
gives no verdict: it only releases the probe slot.
"""

import math
import time
from collections.abc import Awaitable, Callable
from typing import Literal

import httpx

State = Literal["closed", "open", "half_open"]


class CircuitOpen(Exception):
    def __init__(self, upstream: str, retry_after: int) -> None:
        super().__init__(f"circuit for {upstream!r} is open")
        self.upstream = upstream
        self.retry_after = retry_after


class CircuitBreaker:
    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        reset_timeout: float = 30,
        half_open_max: int = 1,
        *,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.name = name
        self.failure_threshold = failure_threshold
        self.reset_timeout = reset_timeout
        self.half_open_max = half_open_max
        self._now = clock
        self.failures = 0
        self.opened_at: float | None = None
        self._probes = 0  # in-flight half-open probes

    @property
    def state(self) -> State:
        if self.opened_at is None:
            return "closed"
        if self._now() - self.opened_at >= self.reset_timeout:
            return "half_open"
        return "open"

    def snapshot(self) -> dict[str, object]:
        return {"state": self.state, "failures": self.failures, "opened_at": self.opened_at}

    def _retry_after(self) -> int:
        if self.opened_at is None:
            return 1
        remaining = self.reset_timeout - (self._now() - self.opened_at)
        return max(1, math.ceil(remaining))

    def _acquire(self) -> bool:
        """Admit a call or raise CircuitOpen. Returns True when the call is a probe."""
        state = self.state
        if state == "closed":
            return False
        if state == "half_open" and self._probes < self.half_open_max:
            self._probes += 1
            return True
        raise CircuitOpen(self.name, self._retry_after())

    def _success(self, probe: bool) -> None:
        if probe or self.state != "open":
            # A success seen while closed resets the consecutive count; a probe success
            # (or a late success after the timer ran out) closes the circuit.
            self.failures = 0
            self.opened_at = None

    def _failure(self, probe: bool) -> None:
        self.failures += 1
        state = self.state
        if probe or state == "half_open":
            self.opened_at = self._now()
        elif state == "closed" and self.failures >= self.failure_threshold:
            self.opened_at = self._now()

    async def call(self, fn: Callable[[], Awaitable[httpx.Response]]) -> httpx.Response:
        probe = self._acquire()
        try:
            try:
                response = await fn()
            except (httpx.TransportError, TimeoutError):
                self._failure(probe)
                raise
            if response.status_code >= 500:
                self._failure(probe)
            else:
                self._success(probe)
            return response
        finally:
            if probe:
                self._probes -= 1
