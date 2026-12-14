"""Orders settings: env-driven, secrets read from Docker secrets at startup."""

from urllib.parse import quote

from shopflow_common.config import BaseServiceSettings, read_secret


class Settings(BaseServiceSettings):
    service_name: str = "orders"
    jwks_url: str = "http://identity-api:8000/.well-known/jwks.json"
    token_url: str = "http://identity-api:8000/oauth/token"
    catalog_url: str = "http://catalog-api:8000"
    payments_url: str = "http://payments-api:8000"
    # Overrides the payments_hmac.key secret (tests).
    hmac_key: str = ""
    # Overrides the client_orders_secret secret (tests).
    client_secret: str = ""
    telemetry_enabled: bool = True
    http_timeout_seconds: float = 5.0

    # Callback replay window (spec extra: 5 min).
    callback_max_skew_seconds: int = 300

    # Saga runner.
    runner_batch_size: int = 20
    runner_poll_seconds: float = 0.2
    runner_lease_seconds: int = 60
    stuck_after_seconds: int = 300

    idempotency_prune_interval_seconds: float = 3600.0
    idempotency_retention_hours: int = 24

    def resolved_database_url(self) -> str:
        if self.database_url:
            return self.database_url
        pw = quote(read_secret("db_orders_password"), safe="")
        return f"postgresql+asyncpg://orders:{pw}@postgres:5432/orders"

    def resolved_amqp_url(self) -> str:
        if self.amqp_url:
            return self.amqp_url
        pw = quote(read_secret("rabbit_orders_password"), safe="")
        return f"amqp://orders:{pw}@rabbitmq:5672/"

    def resolved_hmac_key(self) -> bytes:
        return (self.hmac_key or read_secret("payments_hmac.key")).encode()

    def resolved_client_secret(self) -> str:
        return self.client_secret or read_secret("client_orders_secret")
