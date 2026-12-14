"""Catalog settings: env-driven, secrets read from Docker secrets at startup."""

from urllib.parse import quote

from shopflow_common.config import BaseServiceSettings, read_secret


class Settings(BaseServiceSettings):
    service_name: str = "catalog"
    jwks_url: str = "http://identity-api:8000/.well-known/jwks.json"
    # Unconfirmed reservation TTL (spec: 15 min); tests shorten it.
    reservation_ttl_seconds: int = 900
    sweep_interval_seconds: float = 5.0
    sweep_batch_size: int = 100
    idempotency_prune_interval_seconds: float = 3600.0
    idempotency_retention_hours: int = 24
    telemetry_enabled: bool = True

    def resolved_database_url(self) -> str:
        """DATABASE_URL if given (tests), else built from the db_catalog_password secret."""
        if self.database_url:
            return self.database_url
        pw = quote(read_secret("db_catalog_password"), safe="")
        return f"postgresql+asyncpg://catalog:{pw}@postgres:5432/catalog"

    def resolved_amqp_url(self) -> str:
        """AMQP_URL if given (tests), else built from the rabbit_catalog_password secret."""
        if self.amqp_url:
            return self.amqp_url
        pw = quote(read_secret("rabbit_catalog_password"), safe="")
        return f"amqp://catalog:{pw}@rabbitmq:5672/"
