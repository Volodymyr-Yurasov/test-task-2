"""Chaos applied to payments write endpoints (error, latency, post-commit hang)."""

import asyncio
import random
from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, HTTPException, Request

from payments.domain.chaos import (
    ChaosConfig,
    sample_latency_ms,
    should_error,
    should_timeout,
)


@dataclass
class ChaosGate:
    config: ChaosConfig
    hang_after_commit: bool
    hang_seconds: float

    async def after_commit(self) -> None:
        """timeout_rate: the work is already committed; the caller just never hears back."""
        if self.hang_after_commit:
            await asyncio.sleep(self.hang_seconds)


async def chaos_gate(request: Request) -> ChaosGate:
    state = request.app.state
    rng: random.Random = state.rng
    cfg = await state.chaos.get()
    if should_error(cfg, rng):
        raise HTTPException(500, "chaos_error")
    delay_ms = sample_latency_ms(cfg, rng)
    if delay_ms:
        await asyncio.sleep(delay_ms / 1000)
    return ChaosGate(cfg, should_timeout(cfg, rng), state.settings.timeout_hang_seconds)


Gate = Annotated[ChaosGate, Depends(chaos_gate)]
