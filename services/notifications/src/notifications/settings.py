"""Notifications settings: env-driven, secrets read from Docker secrets at startup."""

from urllib.parse import quote

from shopflow_common.config import BaseServiceSettings, read_secret


class Settings(BaseServiceSettings):
    service_name: str = "notifications"
    telemetry_enabled: bool = True

    def resolved_database_url(self) -> str:
        if self.database_url:
            return self.database_url
        pw = quote(read_secret("db_notifications_password"), safe="")
        return f"postgresql+asyncpg://notifications:{pw}@postgres:5432/notifications"

    def resolved_amqp_url(self) -> str:
        if self.amqp_url:
            return self.amqp_url
        pw = quote(read_secret("rabbit_notifications_password"), safe="")
        return f"amqp://notifications:{pw}@rabbitmq:5672/"
