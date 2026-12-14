"""Payments settings: env-driven, secrets read from Docker secrets at startup."""

from urllib.parse import quote

from shopflow_common.config import BaseServiceSettings, read_secret

from payments.domain.chaos import ChaosConfig


class Settings(BaseServiceSettings):
    service_name: str = "payments"
    jwks_url: str = "http://identity-api:8000/.well-known/jwks.json"
    token_url: str = "http://identity-api:8000/oauth/token"
    orders_callback_url: str = "http://orders-api:8000/internal/payments/callback"
    # Overrides the payments_hmac.key secret (tests).
    hmac_key: str = ""
    telemetry_enabled: bool = True

    # Chaos defaults (env); PUT /admin/chaos overrides them at runtime in the DB.
    chaos_latency_p50_ms: float = 0.0
    chaos_latency_p99_ms: float = 0.0
    chaos_error_rate: float = 0.0
    chaos_timeout_rate: float = 0.0
    chaos_duplicate_callback_rate: float = 0.0
    chaos_fail_authorize: bool = False
    chaos_cache_ttl_seconds: float = 1.0
    # How long a "timeout" chaos response hangs after the work is committed (spec: 60 s).
    timeout_hang_seconds: float = 60.0

    # Processor (simulated provider).
    processor_batch_size: int = 20
    processor_poll_seconds: float = 0.2
    idempotency_prune_interval_seconds: float = 3600.0
    idempotency_retention_hours: int = 24

    def chaos_defaults(self) -> ChaosConfig:
        return ChaosConfig(
            latency_p50_ms=self.chaos_latency_p50_ms,
            latency_p99_ms=self.chaos_latency_p99_ms,
            error_rate=self.chaos_error_rate,
            timeout_rate=self.chaos_timeout_rate,
            duplicate_callback_rate=self.chaos_duplicate_callback_rate,
            fail_authorize=self.chaos_fail_authorize,
        )

    def resolved_database_url(self) -> str:
        if self.database_url:
            return self.database_url
        pw = quote(read_secret("db_payments_password"), safe="")
        return f"postgresql+asyncpg://payments:{pw}@postgres:5432/payments"

    def resolved_amqp_url(self) -> str:
        if self.amqp_url:
            return self.amqp_url
        pw = quote(read_secret("rabbit_payments_password"), safe="")
        return f"amqp://payments:{pw}@rabbitmq:5672/"

    def resolved_hmac_key(self) -> bytes:
        return (self.hmac_key or read_secret("payments_hmac.key")).encode()
