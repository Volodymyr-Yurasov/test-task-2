"""Gateway-specific Prometheus metrics."""

from prometheus_client import Counter

RATELIMIT_ERRORS = Counter(
    "gateway_ratelimit_errors_total",
    "Rate-limit checks that failed because Redis was unavailable (request admitted: fail open)",
)
RATELIMIT_REJECTED = Counter(
    "gateway_ratelimit_rejected_total", "Requests rejected with 429", ["bucket"]
)
UPSTREAM_FAILFAST = Counter(
    "gateway_circuit_open_total", "Requests failed fast because a circuit was open", ["upstream"]
)
