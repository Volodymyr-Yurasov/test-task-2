"""E2E helpers. The compose stack must already be up: `docker compose up -d --build --wait`.

Everything goes through the owning service, never through another service's database:

- user traffic: the gateway (the public entry point); order reads use orders-api's local
  debug port with the same user token, so polling never eats the per-user gateway limit;
- stock resets: `python -m catalog.admin set-stock` inside catalog-api (catalog's tooling);
- chaos: `PUT /admin/chaos` on payments with an `ops` client token (scope admin:chaos);
- assertions on stored state: each service's own database, connected to as THAT service's
  own Postgres role with its own secret (a role cannot even connect to another service's DB);
- broker state: `rabbitmqctl` inside the rabbitmq container; metrics: Prometheus;
  traces: the Jaeger query API.

Ports come from the environment (or the repo's .env, like docker compose) with the compose
defaults, so a machine with remapped ports needs no code change.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import secrets
import subprocess
import sys
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
SECRETS = ROOT / "infra" / "secrets"


def compose_env(name: str, default: str) -> str:
    """A compose variable from the environment, else from the repo's .env, else the default."""
    if name in os.environ:
        return os.environ[name]
    env_file = ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            key, sep, value = line.partition("=")
            if sep and key.strip() == name:
                value = value.strip()
                if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
                    value = value[1:-1]  # compose strips surrounding quotes too
                return value
    return default


GATEWAY = os.environ.get(
    "SHOPFLOW_GATEWAY_URL", f"http://127.0.0.1:{compose_env('SHOPFLOW_GATEWAY_PORT', '8000')}"
)
IDENTITY = os.environ.get("SHOPFLOW_IDENTITY_URL", "http://127.0.0.1:8001")
ORDERS = os.environ.get("SHOPFLOW_ORDERS_URL", "http://127.0.0.1:8003")
PAYMENTS = os.environ.get("SHOPFLOW_PAYMENTS_URL", "http://127.0.0.1:8004")
JAEGER = os.environ.get("SHOPFLOW_JAEGER_URL", "http://127.0.0.1:16686")
PROMETHEUS = os.environ.get("SHOPFLOW_PROMETHEUS_URL", "http://127.0.0.1:9090")
PG_HOST = os.environ.get("SHOPFLOW_PG_HOST", "127.0.0.1")
PG_PORT = int(compose_env("SHOPFLOW_PG_PORT", "5433"))

# Customer location for every order: Kyiv (the single-warehouse test products sit there or
# are the only option anyway).
KYIV = {"lat": 50.4501, "lon": 30.5234}

# Long-running compose services (one-shot *-migrate containers excluded).
LONG_RUNNING = (
    "postgres",
    "rabbitmq",
    "redis",
    "jaeger",
    "prometheus",
    "identity-api",
    "catalog-api",
    "catalog-worker",
    "payments-api",
    "payments-worker",
    "orders-api",
    "orders-worker",
    "gateway-api",
    "notifications-worker",
)
OUTBOX_SERVICES = ("catalog", "orders", "payments")
# The ShopFlow processes (no infra).
APP_SERVICES = tuple(s for s in LONG_RUNNING if s.endswith(("-api", "-worker")))

# ---------------------------------------------------------------------------------------
# opt-in: these tests stop RabbitMQ, kill orders and recreate the gateway of the LIVE stack


def e2e_selected(config: pytest.Config) -> bool:
    """True for `-m e2e` (any marker expression selecting e2e) or SHOPFLOW_E2E=1."""
    if os.environ.get("SHOPFLOW_E2E") == "1":
        return True
    expr = str(config.getoption("markexpr") or "")
    return "e2e" in expr and "not e2e" not in expr


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    if e2e_selected(config):
        return
    skip = pytest.mark.skip(reason="e2e drives the live stack: run with -m e2e or SHOPFLOW_E2E=1")
    for item in items:
        if item.get_closest_marker("e2e") is not None:
            item.add_marker(skip)


# ---------------------------------------------------------------------------------------
# docker


def docker(
    cmd: Sequence[str],
    *,
    timeout: float = 120,
    check: bool = True,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run `docker <cmd...>` (list args, no shell) from the repo root."""
    proc = subprocess.run(
        ["docker", *cmd],
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        check=False,
        env=None if env is None else {**os.environ, **env},
    )
    if check and proc.returncode != 0:
        raise AssertionError(
            f"docker {' '.join(cmd)} failed ({proc.returncode}):\n{proc.stdout}\n{proc.stderr}"
        )
    return proc


async def adocker(cmd: Sequence[str], **kw: Any) -> subprocess.CompletedProcess[str]:
    """docker() without blocking the event loop."""
    return await asyncio.to_thread(docker, cmd, **kw)


def container_id(service: str) -> str:
    """The container of a compose service (running or not)."""
    cid = docker(["compose", "ps", "-a", "-q", service]).stdout.strip().splitlines()
    assert cid, f"no container for compose service {service}"
    return cid[0]


@asynccontextmanager
async def killed(*services: str) -> AsyncIterator[list[str]]:
    """`docker kill` the services' containers; ALWAYS `docker start` them again on exit.

    Docker does not restart a killed `restart: unless-stopped` container by itself, so a
    failing assertion inside the block must never leave it down for the following tests.
    """
    ids = [await asyncio.to_thread(container_id, s) for s in services]
    try:
        for cid in ids:
            await adocker(["kill", cid])
        for cid in ids:
            running = await adocker(["inspect", cid, "--format", "{{.State.Running}}"])
            assert running.stdout.strip() == "false", f"{cid} still running after docker kill"
        yield ids
    finally:
        for cid in ids:
            await adocker(["start", cid])


def service_states() -> dict[str, tuple[str, str]]:
    """compose service -> (state, health) for every long-running service."""
    out = docker(["compose", "ps", "-a", "--format", "json"]).stdout.strip()
    rows: list[dict[str, Any]] = []
    if out.startswith("["):
        rows = json.loads(out)
    else:
        rows = [json.loads(line) for line in out.splitlines() if line.strip()]
    states = {r["Service"]: (r.get("State", ""), r.get("Health", "")) for r in rows}
    return {s: states.get(s, ("missing", "")) for s in LONG_RUNNING}


def unhealthy_services() -> dict[str, tuple[str, str]]:
    return {
        s: (state, health)
        for s, (state, health) in service_states().items()
        if state != "running" or health not in ("healthy", "")
    }


async def wait_stack_healthy(timeout: float = 180) -> None:
    await wait_for(
        lambda: asyncio.to_thread(lambda: not unhealthy_services()),
        timeout,
        interval=2,
        what="every long-running compose service running and healthy",
        last=lambda: asyncio.to_thread(unhealthy_services),
    )


def container_env(service: str) -> dict[str, str]:
    raw = docker(["inspect", container_id(service), "--format", "{{json .Config.Env}}"]).stdout
    env: dict[str, str] = {}
    for item in json.loads(raw):
        key, _, value = item.partition("=")
        env[key] = value
    return env


# ---------------------------------------------------------------------------------------
# waiting


async def wait_for(
    predicate: Callable[[], Any],
    timeout: float,
    *,
    interval: float = 0.5,
    what: str = "condition",
    last: Callable[[], Any] | None = None,
) -> Any:
    """Poll `predicate` (sync or async) until it returns something truthy; return that.

    On timeout raise AssertionError naming `what` and the last observed value (or `last()`).
    """
    deadline = time.monotonic() + timeout
    value: Any = None
    while True:
        value = predicate()
        if inspect.isawaitable(value):
            value = await value
        if value:
            return value
        if time.monotonic() >= deadline:
            seen = last() if last is not None else value
            if inspect.isawaitable(seen):
                seen = await seen
            raise AssertionError(f"timed out after {timeout:.0f}s waiting for {what}; last: {seen}")
        await asyncio.sleep(interval)


# ---------------------------------------------------------------------------------------
# databases (each service's own role and secret)


def db_password(service: str) -> str:
    return (SECRETS / f"db_{service}_password").read_text().strip()


@asynccontextmanager
async def db(service: str) -> AsyncIterator[asyncpg.Connection]:
    """A connection to `service`'s own database as `service`'s own Postgres role."""
    conn = await asyncpg.connect(
        host=PG_HOST,
        port=PG_PORT,
        user=service,
        password=db_password(service),
        database=service,
        timeout=10,
    )
    try:
        yield conn
    finally:
        await conn.close()


async def db_fetch(service: str, sql: str, *args: Any) -> list[asyncpg.Record]:
    async with db(service) as conn:
        return list(await conn.fetch(sql, *args))


async def db_val(service: str, sql: str, *args: Any) -> Any:
    async with db(service) as conn:
        return await conn.fetchval(sql, *args)


async def outbox_backlog() -> dict[str, int]:
    """Unpublished outbox rows per producing service, read from each service's own DB."""
    return {
        s: int(await db_val(s, "SELECT count(*) FROM outbox WHERE published_at IS NULL"))
        for s in OUTBOX_SERVICES
    }


def dlq_depths() -> dict[str, int]:
    """Messages per `*.dlq` queue, from the broker itself."""
    out = docker(
        [
            "compose",
            "exec",
            "-T",
            "rabbitmq",
            "rabbitmqctl",
            "list_queues",
            "-q",
            "name",
            "messages",
        ]
    ).stdout
    depths: dict[str, int] = {}
    for line in out.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0].endswith(".dlq") and parts[1].isdigit():
            depths[parts[0]] = int(parts[1])
    assert depths, f"no DLQ queues found in:\n{out}"
    return depths


# ---------------------------------------------------------------------------------------
# metrics and traces


async def prom_query(query: str) -> list[dict[str, Any]]:
    async with httpx.AsyncClient(timeout=10) as c:
        r = await c.get(f"{PROMETHEUS}/api/v1/query", params={"query": query})
    r.raise_for_status()
    result: list[dict[str, Any]] = r.json()["data"]["result"]
    return result


async def prom_scalar(query: str) -> float | None:
    result = await prom_query(query)
    return float(result[0]["value"][1]) if result else None


def new_traceparent() -> tuple[str, str]:
    """(trace_id, W3C traceparent header) for a fresh sampled root chosen by the test."""
    trace_id = secrets.token_hex(16)
    return trace_id, f"00-{trace_id}-{secrets.token_hex(8)}-01"


@dataclass(frozen=True)
class Span:
    service: str
    name: str
    trace_id: str
    tags: dict[str, Any]


async def jaeger_trace(trace_id: str) -> list[Span]:
    """All spans of one trace, by id (`/api/traces` search ignores `lookback`)."""
    async with httpx.AsyncClient(timeout=10) as c:
        r = await c.get(f"{JAEGER}/api/traces/{trace_id}")
    if r.status_code == 404:
        return []
    r.raise_for_status()
    spans: list[Span] = []
    for t in r.json().get("data") or []:
        procs = {pid: p["serviceName"] for pid, p in t["processes"].items()}
        for s in t["spans"]:
            spans.append(
                Span(
                    procs[s["processID"]],
                    s["operationName"],
                    s["traceID"],
                    {tag["key"]: tag["value"] for tag in s.get("tags", [])},
                )
            )
    return spans


async def jaeger_search(service: str, tags: dict[str, str], start_s: float) -> set[str]:
    """Trace ids of `service` spans carrying `tags`, between start_s and now (start/end in us)."""
    params = {
        "service": service,
        "tags": json.dumps(tags),
        "start": str(int(start_s * 1_000_000)),
        "end": str(int((time.time() + 5) * 1_000_000)),
        "limit": "50",
    }
    async with httpx.AsyncClient(timeout=10) as c:
        r = await c.get(f"{JAEGER}/api/traces", params=params)
    r.raise_for_status()
    return {t["traceID"] for t in r.json().get("data") or []}


# ---------------------------------------------------------------------------------------
# users, ops client, orders


@dataclass(frozen=True)
class User:
    id: str
    email: str
    password: str
    token: str

    @property
    def auth(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token}"}


async def ensure_user(email: str, password: str) -> User:
    """Register through the gateway (409 = exists already), then log in."""
    async with httpx.AsyncClient(base_url=GATEWAY, timeout=15) as c:
        r = await c.post("/auth/register", json={"email": email, "password": password})
        assert r.status_code in (201, 409), r.text
        login = await c.post("/auth/login", json={"email": email, "password": password})
        assert login.status_code == 200, login.text
    token = login.json()["access_token"]
    return User(_jwt_sub(token), email, password, token)


def _jwt_sub(token: str) -> str:
    import base64

    payload = token.split(".")[1]
    payload += "=" * (-len(payload) % 4)
    return str(json.loads(base64.urlsafe_b64decode(payload))["sub"])


_tokens: dict[tuple[str, str], tuple[str, float]] = {}


def client_token(client_id: str, scope: str) -> str:
    """client_credentials token from identity for one OAuth client (cached until near expiry)."""
    cached = _tokens.get((client_id, scope))
    if cached is not None and cached[1] > time.monotonic() + 30:
        return cached[0]
    r = httpx.post(
        f"{IDENTITY}/oauth/token",
        data={
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": (SECRETS / f"client_{client_id}_secret").read_text().strip(),
            "scope": scope,
        },
        timeout=10,
    )
    assert r.status_code == 200, r.text
    body = r.json()
    token = str(body["access_token"])
    _tokens[(client_id, scope)] = (token, time.monotonic() + float(body["expires_in"]))
    return token


def ops_token() -> str:
    """Token of the `ops` client (operator tooling: chaos and saga admin)."""
    return client_token("ops", "admin:chaos admin:saga")


def payments_writer_token() -> str:
    """A payments:write token. The `orders` client is the only one holding that scope (it
    drives the saga); scenario 4 uses it to issue a refund through the payments API."""
    return client_token("orders", "payments:write")


def restart_counts(services: Sequence[str]) -> dict[str, int]:
    """Docker's RestartCount per compose service (restart-policy restarts, not manual ones)."""
    return {
        s: int(docker(["inspect", container_id(s), "--format", "{{.RestartCount}}"]).stdout)
        for s in services
    }


async def place_order(
    client: httpx.AsyncClient,
    user: User,
    lines: list[tuple[str, int]],
    *,
    key: str | None = None,
    headers: dict[str, str] | None = None,
) -> str:
    """POST /orders through the gateway; returns the order id (expects 202)."""
    r = await client.post(
        f"{GATEWAY}/orders",
        json={"lines": [{"product_id": p, "qty": q} for p, q in lines], "location": KYIV},
        headers={**user.auth, "Idempotency-Key": key or str(uuid.uuid4()), **(headers or {})},
    )
    assert r.status_code == 202, (r.status_code, r.text)
    return str(r.json()["order_id"])


async def get_order(client: httpx.AsyncClient, user: User, order_id: str) -> dict[str, Any]:
    """GET /orders/{id} as the owner: {"order": ..., "saga": ...}."""
    r = await client.get(f"{ORDERS}/orders/{order_id}", headers=user.auth)
    assert r.status_code == 200, (r.status_code, r.text)
    body: dict[str, Any] = r.json()
    return body


async def wait_order_final(
    client: httpx.AsyncClient, user: User, order_id: str, timeout: float
) -> dict[str, Any]:
    """Wait until the order is CONFIRMED or CANCELLED AND its saga is terminal."""

    async def final() -> dict[str, Any] | None:
        try:
            view = await get_order(client, user, order_id)
        except httpx.TransportError:
            return None  # orders-api is down (a kill scenario) or restarting: keep waiting
        done = view["order"]["status"] in ("CONFIRMED", "CANCELLED")
        terminal = view["saga"]["status"] in ("COMPLETED", "CANCELLED")
        return view if done and terminal else None

    async def last() -> Any:
        try:
            v = await get_order(client, user, order_id)
        except httpx.TransportError as exc:
            return f"orders-api unreachable: {exc!r}"
        return {"order": v["order"]["status"], "saga": (v["saga"]["status"], v["saga"]["step"])}

    result: dict[str, Any] = await wait_for(
        final, timeout, what=f"order {order_id} to finish", last=last
    )
    return result


# ---------------------------------------------------------------------------------------
# catalog stock


@dataclass(frozen=True)
class StockLevel:
    available: int
    reserved: int


async def stock_of(product_id: str) -> StockLevel:
    row = await db_fetch(
        "catalog",
        "SELECT COALESCE(sum(available), 0) AS a, COALESCE(sum(reserved), 0) AS r "
        "FROM stock WHERE product_id = $1",
        uuid.UUID(product_id),
    )
    return StockLevel(int(row[0]["a"]), int(row[0]["r"]))


async def reservations_of(order_id: str) -> list[asyncpg.Record]:
    return await db_fetch(
        "catalog",
        "SELECT id, status FROM reservations WHERE order_id = $1",
        uuid.UUID(order_id),
    )


async def reset_stock(product_id: str, qty: int) -> None:
    """Put `qty` available in the product's first warehouse and 0 in the others.

    Waits until no live reservation holds the product (reserved == 0), so a leftover saga
    from an earlier run cannot hand stock back in the middle of this test.
    """

    async def no_holds() -> bool:
        return (await stock_of(product_id)).reserved == 0

    await wait_for(
        no_holds, 60, what=f"no reserved stock of {product_id}", last=lambda: stock_of(product_id)
    )
    warehouses = await db_fetch(
        "catalog",
        "SELECT w.id FROM stock s JOIN warehouses w ON w.id = s.warehouse_id "
        "WHERE s.product_id = $1 ORDER BY w.name",
        uuid.UUID(product_id),
    )
    assert warehouses, f"product {product_id} has no stock rows (seed missing?)"
    for i, w in enumerate(warehouses):
        await adocker(
            [
                "compose",
                "exec",
                "-T",
                "catalog-api",
                "python",
                "-m",
                "catalog.admin",
                "set-stock",
                "--product",
                product_id,
                "--warehouse",
                str(w["id"]),
                "--available",
                str(qty if i == 0 else 0),
            ]
        )
    assert await stock_of(product_id) == StockLevel(qty, 0)


# ---------------------------------------------------------------------------------------
# payments chaos

_CHAOS_ENV = {
    "latency_p50_ms": "CHAOS_LATENCY_P50_MS",
    "latency_p99_ms": "CHAOS_LATENCY_P99_MS",
    "error_rate": "CHAOS_ERROR_RATE",
    "timeout_rate": "CHAOS_TIMEOUT_RATE",
    "duplicate_callback_rate": "CHAOS_DUPLICATE_CALLBACK_RATE",
    "fail_authorize": "CHAOS_FAIL_AUTHORIZE",
}


def chaos_baseline_from_env(env: dict[str, str]) -> dict[str, Any]:
    """The CHAOS_* baseline payments-api starts with (its container env, compose defaults)."""
    cfg: dict[str, Any] = {}
    for field, var in _CHAOS_ENV.items():
        raw = env.get(var, "")
        if field == "fail_authorize":
            cfg[field] = raw.strip().lower() in ("1", "true", "yes", "on")
        else:
            cfg[field] = float(raw or 0)
    return cfg


async def put_chaos(cfg: dict[str, Any], settle: float) -> dict[str, Any]:
    """PUT the COMPLETE chaos config, then wait out the api/worker chaos cache."""
    async with httpx.AsyncClient(timeout=10) as c:
        r = await c.put(
            f"{PAYMENTS}/admin/chaos",
            json=cfg,
            headers={"Authorization": f"Bearer {await asyncio.to_thread(ops_token)}"},
        )
    assert r.status_code == 200, r.text
    applied: dict[str, Any] = r.json()
    assert applied == cfg, (applied, cfg)
    await asyncio.sleep(settle)
    return applied


# ---------------------------------------------------------------------------------------
# fixtures


@dataclass(frozen=True)
class Stack:
    products: dict[str, str]  # sku -> product id
    chaos_baseline: dict[str, Any]
    chaos_settle: float


@pytest.fixture(scope="session")
def stack() -> Stack:
    """Checks the stack is up and healthy, seeds demo data (idempotent), reads the baseline."""
    bad = unhealthy_services()
    assert not bad, (
        f"the compose stack is not up and healthy: {bad}. "
        "Start it with `docker compose up -d --build --wait`."
    )
    seed = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "load_demo_data.py"), "--json"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )
    assert seed.returncode == 0, f"load_demo_data failed:\n{seed.stdout}\n{seed.stderr}"
    data = json.loads(seed.stdout.strip().splitlines()[-1])
    env = container_env("payments-api")
    ttl = float(env.get("CHAOS_CACHE_TTL_SECONDS") or 1)
    return Stack(
        products={p["sku"]: p["id"] for p in data["products"]},
        chaos_baseline=chaos_baseline_from_env(env),
        chaos_settle=ttl + 0.5,
    )


@pytest.fixture(autouse=True)
async def _healthy_stack_and_baseline_chaos(stack: Stack) -> AsyncIterator[None]:
    """Every test starts on a healthy stack with baseline chaos, and restores the baseline
    afterwards even when it fails."""
    await wait_stack_healthy()
    await put_chaos(stack.chaos_baseline, stack.chaos_settle)
    try:
        yield
    finally:
        # Chaos first, on its own: a stack that never recovers must not also leave chaos on.
        # (payments-api may itself be down; its restart resets chaos to the env baseline.)
        try:
            await put_chaos(stack.chaos_baseline, stack.chaos_settle)
            restored = True
        except Exception:  # noqa: BLE001 - retried below once the stack is healthy again
            restored = False
        await wait_stack_healthy()
        if not restored:
            await put_chaos(stack.chaos_baseline, stack.chaos_settle)


SetChaos = Callable[..., Awaitable[dict[str, Any]]]


@pytest.fixture
def set_chaos(stack: Stack) -> SetChaos:
    """set_chaos(**overrides): baseline + overrides as one complete PUT (the api resets to the
    env baseline on start, so a partial patch could stack on a stale override)."""

    async def apply(**overrides: Any) -> dict[str, Any]:
        unknown = set(overrides) - set(stack.chaos_baseline)
        assert not unknown, f"unknown chaos fields {unknown}"
        return await put_chaos({**stack.chaos_baseline, **overrides}, stack.chaos_settle)

    return apply


@pytest.fixture
async def user_token() -> User:
    """A fresh user per test: its own rate-limit buckets and orders."""
    return await ensure_user(f"e2e-{uuid.uuid4().hex[:12]}@shopflow.local", "e2e-password-123")


@pytest.fixture
async def http() -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(timeout=30) as c:
        yield c


LOAD_USER_EMAIL = "e2e-load@shopflow.local"
LOAD_USER_PASSWORD = "e2e-load-password-123"
LOAD_LIMITS = {"all": 10_000, "post_orders": 1_000}


def _recreate_gateway(overrides: str) -> None:
    """Recreate gateway-api with RATE_LIMIT_OVERRIDES=`overrides` (compose passthrough).

    The recreate interpolates docker-compose.yml from THIS process's environment plus the
    repo's .env: values in .env are kept, but a variable that was only exported in the shell
    that originally started the stack is lost (export it here too, or put it in .env).
    """
    docker(
        ["compose", "up", "-d", "--no-deps", "--no-build", "--wait", "gateway-api"],
        env={"RATE_LIMIT_OVERRIDES": overrides},
        timeout=180,
    )


def _gateway_overrides() -> str:
    return container_env("gateway-api").get("RATE_LIMIT_OVERRIDES", "")


@pytest.fixture
async def load_user() -> AsyncIterator[User]:
    """The dedicated load-test user, with its gateway limits raised through the
    RATE_LIMIT_OVERRIDES env of gateway-api (only for this user; restored afterwards).

    The value to restore is the CONFIGURED one (environment / .env, empty by default), not
    what the container currently runs: a run that died before its restore leaves the override
    on the container, and this restores it anyway.
    """
    user = await ensure_user(LOAD_USER_EMAIL, LOAD_USER_PASSWORD)
    configured = compose_env("RATE_LIMIT_OVERRIDES", "")
    merged = json.loads(configured) if configured.strip() else {}
    merged[user.id] = LOAD_LIMITS
    wanted = json.dumps(merged, separators=(",", ":"))
    if await asyncio.to_thread(_gateway_overrides) != wanted:
        await asyncio.to_thread(_recreate_gateway, wanted)
    try:
        yield user
    finally:
        if await asyncio.to_thread(_gateway_overrides) != configured:
            await asyncio.to_thread(_recreate_gateway, configured)


Lap = Callable[[str], None]


@pytest.fixture
def lap() -> Iterator[Lap]:
    """lap("label") prints elapsed time since the test started (shown with -s / on failure)."""
    t0 = time.monotonic()

    def mark(label: str) -> None:
        print(f"[{time.monotonic() - t0:6.1f}s] {label}", flush=True)

    yield mark
