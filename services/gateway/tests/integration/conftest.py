import os

os.environ.setdefault("TELEMETRY_ENABLED", "false")  # before gateway.main is imported
from collections.abc import AsyncIterator, Iterator

import httpx
import pytest
import pytest_asyncio
import redis.asyncio as aioredis
import respx
from gateway.main import create_app
from gateway.settings import Settings
from gateway_support import KID, UPSTREAMS, Clock, Keys, client_for, make_settings, verifier
from shopflow_common.auth.testing import FakeJwksServer, generate_rsa_keypair
from testcontainers.community.redis import RedisContainer


@pytest.fixture(scope="session")
def redis_url() -> Iterator[str]:
    with RedisContainer("redis:7") as r:
        yield f"redis://{r.get_container_host_ip()}:{r.get_exposed_port(6379)}/0"


@pytest.fixture(scope="session")
def keys() -> Keys:
    private = generate_rsa_keypair()
    return Keys(private=private, jwks=FakeJwksServer((private.public_key(), KID)))


@pytest_asyncio.fixture
async def redis(redis_url: str) -> AsyncIterator[aioredis.Redis]:
    r = aioredis.from_url(redis_url, decode_responses=True)
    await r.flushdb()
    yield r
    await r.aclose()


@pytest.fixture
def settings(redis_url: str, redis: aioredis.Redis) -> Settings:
    return make_settings(redis_url)


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def mock() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_called=False) as router:
        router.post(UPSTREAMS["identity"] + "/oauth/token", name="token").respond(
            200, json={"access_token": "svc-token", "expires_in": 900, "token_type": "Bearer"}
        )
        yield router


@pytest_asyncio.fixture
async def app(settings: Settings, keys: Keys, clock: Clock, mock: respx.MockRouter):
    application = create_app(settings, verifier(keys), clock=clock)
    async with application.router.lifespan_context(application):
        yield application


@pytest_asyncio.fixture
async def client(app: object) -> AsyncIterator[httpx.AsyncClient]:
    async with client_for(app) as c:
        yield c
