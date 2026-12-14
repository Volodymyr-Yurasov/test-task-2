"""Gateway settings: env-driven, the service-client secret is read from a Docker secret."""

from shopflow_common.config import BaseServiceSettings, read_secret


class Settings(BaseServiceSettings):
    service_name: str = "gateway"
    jwks_url: str = "http://identity-api:8000/.well-known/jwks.json"
    token_url: str = "http://identity-api:8000/oauth/token"
    redis_url: str = "redis://redis:6379/0"
    identity_url: str = "http://identity-api:8000"
    orders_url: str = "http://orders-api:8000"
    catalog_url: str = "http://catalog-api:8000"
    payments_url: str = "http://payments-api:8000"
    # Overrides the client_gateway_secret secret (tests).
    client_secret: str = ""
    telemetry_enabled: bool = True

    # Rate limits (spec): per user 100 req/min, 10 POST /orders per min; per IP when anonymous.
    rate_limit_all: int = 100
    rate_limit_post_orders: int = 10
    rate_window_seconds: int = 60
    # Fail fast on a sick Redis: the limiter fails open, the cache is skipped.
    redis_timeout_seconds: float = 0.5

    # Circuit breakers (one per upstream, per replica).
    breaker_failure_threshold: int = 5
    breaker_reset_seconds: float = 30.0
    breaker_half_open_max: int = 1

    proxy_timeout_seconds: float = 10.0
    # Public edge: request bodies are capped before anything is buffered (413 beyond).
    max_body_bytes: int = 1024 * 1024
    # Deadline for fetching the gateway's service token (identity), separate from the
    # upstream call it is for, so identity trouble is never blamed on that upstream.
    token_timeout_seconds: float = 1.0
    aggregate_timeout_seconds: float = 2.0
    product_cache_ttl_seconds: int = 60

    def resolved_client_secret(self) -> str:
        return self.client_secret or read_secret("client_gateway_secret")
