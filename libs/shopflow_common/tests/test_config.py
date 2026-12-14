from pathlib import Path

import pytest
from shopflow_common.config import BaseServiceSettings, read_secret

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
