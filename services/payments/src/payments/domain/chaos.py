"""Chaos configuration and the pure maths behind it (no I/O)."""

import math
import random

from pydantic import BaseModel, ConfigDict, Field, model_validator

MAX_LATENCY_MS = 30_000.0
Z99 = 2.3263478740408408  # standard-normal 99th percentile


class ChaosConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    latency_p50_ms: float = Field(0.0, ge=0, le=MAX_LATENCY_MS)
    latency_p99_ms: float = Field(0.0, ge=0, le=MAX_LATENCY_MS)
    error_rate: float = Field(0.0, ge=0, le=1)
    timeout_rate: float = Field(0.0, ge=0, le=1)
    duplicate_callback_rate: float = Field(0.0, ge=0, le=1)
    fail_authorize: bool = False

    @model_validator(mode="after")
    def _p99_not_below_p50(self) -> "ChaosConfig":
        if self.latency_p99_ms < self.latency_p50_ms and self.latency_p99_ms != 0:
            raise ValueError("latency_p99_ms must be >= latency_p50_ms")
        return self


def sample_latency_ms(cfg: ChaosConfig, rng: random.Random) -> float:
    """Lognormal sample with median p50 and 99th percentile p99, capped at 30 s.

    mu = ln(p50), sigma = (ln(p99) - ln(p50)) / z99. A zero p50 disables latency; a p99 below
    p50 (including 0) degenerates to the constant p50.
    """
    p50 = cfg.latency_p50_ms
    if p50 <= 0:
        return 0.0
    p99 = max(cfg.latency_p99_ms, p50)
    sigma = (math.log(p99) - math.log(p50)) / Z99
    return min(rng.lognormvariate(math.log(p50), sigma), MAX_LATENCY_MS)


def _hit(rate: float, rng: random.Random) -> bool:
    return rate > 0 and rng.random() < rate


def should_error(cfg: ChaosConfig, rng: random.Random) -> bool:
    return _hit(cfg.error_rate, rng)


def should_timeout(cfg: ChaosConfig, rng: random.Random) -> bool:
    return _hit(cfg.timeout_rate, rng)


def should_duplicate(cfg: ChaosConfig, rng: random.Random) -> bool:
    return _hit(cfg.duplicate_callback_rate, rng)
