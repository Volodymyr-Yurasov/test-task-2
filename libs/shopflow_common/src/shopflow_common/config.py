"""Shared settings and secret loading."""

import os
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_SECRETS_DIR = "/run/secrets"


def read_secret(name: str) -> str:
    """Read a Docker secret; the directory can be overridden with SECRETS_DIR."""
    base = Path(os.environ.get("SECRETS_DIR", DEFAULT_SECRETS_DIR))
    return (base / name).read_text().strip()


class BaseServiceSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=None, extra="ignore")

    service_name: str = "shopflow"
    database_url: str = ""
    amqp_url: str = ""
    redis_url: str = ""
    otlp_endpoint: str = "http://jaeger:4317"
    jwks_url: str = ""
    # Worker processes serve /health/* and /metrics on this port (see worker_http).
    worker_http_port: int = 9100
