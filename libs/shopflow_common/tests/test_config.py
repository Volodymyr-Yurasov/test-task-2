from pathlib import Path

import pytest
from shopflow_common.config import BaseServiceSettings, read_secret, service_amqp_url

pytestmark = pytest.mark.unit


def test_read_secret_strips_and_honours_secrets_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "pw").write_text("s3cret\n")
    monkeypatch.setenv("SECRETS_DIR", str(tmp_path))
    assert read_secret("pw") == "s3cret"


def test_settings_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SERVICE_NAME", "orders")
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://u:p@h/db")
    assert BaseServiceSettings().service_name == "orders"


def test_service_amqp_url_uses_the_services_own_broker_user(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "rabbit_orders_password").write_text("p@ss/word\n")
    monkeypatch.setenv("SECRETS_DIR", str(tmp_path))
    assert service_amqp_url("orders") == "amqp://orders:p%40ss%2Fword@rabbitmq:5672/"
    assert service_amqp_url("orders", host="localhost:5673") == (
        "amqp://orders:p%40ss%2Fword@localhost:5673/"
    )
    with pytest.raises(OSError):
        service_amqp_url("catalog")  # secret not mounted
