import math
import random

import pytest
from payments.domain.chaos import (
    MAX_LATENCY_MS,
    ChaosConfig,
    sample_latency_ms,
    should_duplicate,
    should_error,
    should_timeout,
)
from pydantic import ValidationError

pytestmark = pytest.mark.unit


def test_latency_distribution_matches_p50_p99():
    cfg = ChaosConfig(latency_p50_ms=100, latency_p99_ms=400)
    rng = random.Random(1234)
    samples = sorted(sample_latency_ms(cfg, rng) for _ in range(2000))
    p50 = samples[len(samples) // 2]
    p99 = samples[int(len(samples) * 0.99)]
    assert p50 == pytest.approx(100, rel=0.15)
    assert p99 == pytest.approx(400, rel=0.15)


def test_zero_latency_config_samples_zero():
    cfg = ChaosConfig()
    assert sample_latency_ms(cfg, random.Random(1)) == 0.0


def test_latency_is_capped():
    cfg = ChaosConfig(latency_p50_ms=25_000, latency_p99_ms=30_000)
    rng = random.Random(1)
    xs = [sample_latency_ms(cfg, rng) for _ in range(500)]
    assert max(xs) == MAX_LATENCY_MS  # the cap was actually hit
    assert MAX_LATENCY_MS == 30_000


def test_p99_equal_p50_is_constant():
    cfg = ChaosConfig(latency_p50_ms=50, latency_p99_ms=50)
    assert sample_latency_ms(cfg, random.Random(3)) == pytest.approx(50)


def test_rates_are_probabilities():
    rng = random.Random(7)
    assert not any(should_error(ChaosConfig(error_rate=0.0), rng) for _ in range(500))
    assert all(should_error(ChaosConfig(error_rate=1.0), rng) for _ in range(500))
    assert all(should_timeout(ChaosConfig(timeout_rate=1.0), rng) for _ in range(50))
    assert all(should_duplicate(ChaosConfig(duplicate_callback_rate=1.0), rng) for _ in range(50))
    hits = sum(should_error(ChaosConfig(error_rate=0.3), rng) for _ in range(4000))
    assert math.isclose(hits / 4000, 0.3, abs_tol=0.04)


@pytest.mark.parametrize(
    "kw",
    [
        {"error_rate": 1.1},
        {"timeout_rate": -0.1},
        {"duplicate_callback_rate": 2},
        {"latency_p50_ms": -1},
        {"latency_p50_ms": 500, "latency_p99_ms": 100},
        {"latency_p99_ms": 10**9},
    ],
)
def test_config_validates_ranges(kw):
    with pytest.raises(ValidationError):
        ChaosConfig(**kw)
