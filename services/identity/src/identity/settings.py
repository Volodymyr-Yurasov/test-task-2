"""Identity settings: env-driven, secrets read from Docker secrets at startup."""

from urllib.parse import quote

from shopflow_common.config import BaseServiceSettings, read_secret


class Settings(BaseServiceSettings):
    service_name: str = "identity"
    redis_url: str = "redis://redis:6379/0"
    issuer: str = "shopflow-identity"
    audience: str = "shopflow"
    access_ttl_seconds: int = 900
    refresh_ttl_seconds: int = 7 * 24 * 3600
    login_max_failures: int = 5
    login_window_seconds: int = 900
    # How long the API trusts its in-memory view of signing keys; key CLI changes
    # therefore take effect within this many seconds, without a restart.
    key_cache_ttl_seconds: float = 10
    telemetry_enabled: bool = True

    def resolved_database_url(self) -> str:
        """DATABASE_URL if given (tests), else built from the db_identity_password secret."""
        if self.database_url:
            return self.database_url
        pw = quote(read_secret("db_identity_password"), safe="")
        return f"postgresql+asyncpg://identity:{pw}@postgres:5432/identity"

    def read_kek(self) -> str:
        return read_secret("jwt_kek")
