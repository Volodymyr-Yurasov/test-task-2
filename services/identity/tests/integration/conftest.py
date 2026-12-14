import os

os.environ.setdefault("TELEMETRY_ENABLED", "false")  # before identity.main is imported
import secrets as pysecrets
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
import redis.asyncio as aioredis
from alembic import command
from alembic.config import Config
from cryptography.fernet import Fernet
from identity import seed
from identity.domain.keys import Kek
from identity.main import create_app
from identity.settings import Settings
from shopflow_common.auth.testing import generate_rsa_keypair
from shopflow_common.db import make_engine, session_factory
from sqlalchemy import text
from testcontainers.community.postgres import PostgresContainer
from testcontainers.community.redis import RedisContainer

from cryptography.hazmat.primitives import serialization  # isort: skip

SERVICE_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="session")
def secrets_dir(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    d = tmp_path_factory.mktemp("secrets")
    for n in (1, 2):
        pem = generate_rsa_keypair().private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        (d / f"jwt_key_{n}.pem").write_bytes(pem)
    (d / "jwt_kek").write_text(Fernet.generate_key().decode())
    for name in seed.CLIENT_SCOPES:
        (d / f"client_{name}_secret").write_text(pysecrets.token_urlsafe(32))
    (d / "db_identity_password").write_text("unused-in-tests")
    old = os.environ.get("SECRETS_DIR")
    os.environ["SECRETS_DIR"] = str(d)
    yield d
    if old is None:
        os.environ.pop("SECRETS_DIR", None)
    else:
        os.environ["SECRETS_DIR"] = old


@pytest.fixture(scope="session")
def pg_url() -> Iterator[str]:
    with PostgresContainer("postgres:16", driver="asyncpg") as pg:
        yield pg.get_connection_url()


@pytest.fixture(scope="session")
def redis_url() -> Iterator[str]:
    with RedisContainer("redis:7") as r:
        yield f"redis://{r.get_container_host_ip()}:{r.get_exposed_port(6379)}/0"


@pytest.fixture(scope="session")
def migrated(pg_url: str, secrets_dir: Path) -> str:
    cfg = Config(str(SERVICE_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(SERVICE_ROOT / "alembic"))
    cfg.set_main_option("sqlalchemy.url", pg_url.replace("%", "%%"))
    command.upgrade(cfg, "head")  # real migration, not create_all
    return pg_url


@pytest.fixture
def settings(migrated: str, redis_url: str) -> Settings:
    return Settings(
        database_url=migrated,
        redis_url=redis_url,
        key_cache_ttl_seconds=0,  # CLI changes visible immediately
        telemetry_enabled=False,
    )


@pytest_asyncio.fixture
async def app(settings: Settings, secrets_dir: Path) -> AsyncIterator[object]:
    engine = make_engine(settings.database_url)
    async with engine.begin() as conn:
        await conn.execute(
            text("TRUNCATE refresh_tokens, users, signing_keys, oauth_clients CASCADE")
        )
    r = aioredis.from_url(settings.redis_url)
    await r.flushdb()
    await r.aclose()
    await seed.run_seed(session_factory(engine), Kek(settings.read_kek()))
    await engine.dispose()
    application = create_app(settings)
    async with application.router.lifespan_context(application):
        yield application


@pytest_asyncio.fixture
async def client(app: object) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app)  # type: ignore[arg-type]
    async with httpx.AsyncClient(transport=transport, base_url="http://identity") as c:
        yield c


@pytest_asyncio.fixture
async def db(settings: Settings, app: object) -> AsyncIterator[object]:
    engine = make_engine(settings.database_url)
    yield session_factory(engine)
    await engine.dispose()
