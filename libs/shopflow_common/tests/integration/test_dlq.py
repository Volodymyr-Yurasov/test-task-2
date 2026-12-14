import json
import uuid
from collections.abc import AsyncIterator

import aio_pika
import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI, HTTPException
from rabbit_support import Rabbit, declare_consumer_topology, delete_consumer_topology
from shopflow_common import metrics
from shopflow_common.messaging import dlq, dlq_cli

pytestmark = pytest.mark.integration


@pytest_asyncio.fixture
async def service(rabbit: Rabbit) -> AsyncIterator[str]:
    name = f"t{uuid.uuid4().hex[:10]}"
    await declare_consumer_topology(rabbit.url, name, [])
    yield name
    await delete_consumer_topology(rabbit.url, name)


async def put_dead(url: str, service: str, n: int = 1) -> list[str]:
    """Put n dead messages straight into <service>.dlq, shaped like the consumer's."""
    ids = []
    conn = await aio_pika.connect(url)
    try:
        ch = await conn.channel()
        for i in range(n):
            mid = str(uuid.uuid4())
            ids.append(mid)
            await ch.default_exchange.publish(
                aio_pika.Message(
                    json.dumps({"message_id": mid, "i": i}).encode(),
                    message_id=mid,
                    content_type="application/json",
                    headers={
                        "traceparent": "00-" + "a" * 32 + "-" + "b" * 16 + "-01",
                        "x-retry-count": 5,
                        "x-death-reason": "RuntimeError: boom",
                        "x-failed-at": "2026-12-14T10:00:00+00:00",
                    },
                ),
                routing_key=f"{service}.dlq",
            )
    finally:
        await conn.close()
    return ids


async def drain(url: str, queue: str) -> list[aio_pika.abc.AbstractIncomingMessage]:
    conn = await aio_pika.connect(url)
    got = []
    try:
        ch = await conn.channel()
        q = await ch.get_queue(queue)
        while (m := await q.get(fail=False, no_ack=True)) is not None:
            got.append(m)
    finally:
        await conn.close()
    return got


async def test_list_and_show_do_not_consume(rabbit: Rabbit, service: str) -> None:
    ids = await put_dead(rabbit.url, service, 3)
    for _ in range(2):
        msgs = await dlq.list_messages(rabbit.url, service)
        assert [m.message_id for m in msgs] == ids  # order preserved, nothing consumed
    shown = await dlq.get_message(rabbit.url, service, ids[1])
    assert shown is not None
    assert shown.headers["x-death-reason"] == "RuntimeError: boom"
    assert json.loads(shown.body)["i"] == 1
    assert await dlq.get_message(rabbit.url, service, str(uuid.uuid4())) is None
    assert [m.message_id for m in await dlq.list_messages(rabbit.url, service)] == ids
    assert metrics.DLQ_MESSAGES.labels(queue=f"{service}.dlq")._value.get() == 3


async def test_purge_by_id_and_all(rabbit: Rabbit, service: str) -> None:
    ids = await put_dead(rabbit.url, service, 3)
    assert await dlq.purge(rabbit.url, service, ids[0]) == 1
    assert [m.message_id for m in await dlq.list_messages(rabbit.url, service)] == ids[1:]
    assert await dlq.purge(rabbit.url, service, str(uuid.uuid4())) == 0
    assert await dlq.purge(rabbit.url, service, None) == 2
    assert await dlq.list_messages(rabbit.url, service) == []
    assert metrics.DLQ_MESSAGES.labels(queue=f"{service}.dlq")._value.get() == 0


async def test_replay_strips_retry_headers_and_targets_own_queue(
    rabbit: Rabbit, service: str
) -> None:
    ids = await put_dead(rabbit.url, service, 2)
    assert await dlq.replay(rabbit.url, service, None) == 2
    back = await drain(rabbit.url, f"{service}.events")
    assert [m.message_id for m in back] == ids
    for m in back:
        assert not {"x-retry-count", "x-death-reason", "x-failed-at", "x-death"} & set(m.headers)
        assert str(m.headers["traceparent"]).startswith("00-" + "a" * 32)  # trace kept
    assert await dlq.list_messages(rabbit.url, service) == []


async def test_cli_list_show_replay_purge(
    rabbit: Rabbit, service: str, capsys: pytest.CaptureFixture[str]
) -> None:
    ids = await put_dead(rabbit.url, service, 3)
    base = ["--service", service, "--amqp-url", rabbit.url]
    assert await dlq_cli.amain(["list", *base]) == 0
    listed = json.loads(capsys.readouterr().out)
    assert [m["message_id"] for m in listed] == ids
    assert await dlq_cli.amain(["show", *base, "--id", ids[0]]) == 0
    shown = json.loads(capsys.readouterr().out)
    assert shown["headers"]["x-death-reason"] == "RuntimeError: boom"
    assert shown["body"] == {"message_id": ids[0], "i": 0}
    assert await dlq_cli.amain(["show", *base, "--id", str(uuid.uuid4())]) == 1
    capsys.readouterr()
    assert await dlq_cli.amain(["replay", *base, "--id", ids[0]]) == 0
    assert await dlq_cli.amain(["purge", *base, "--all"]) == 0
    assert await dlq.list_messages(rabbit.url, service) == []
    assert [m.message_id for m in await drain(rabbit.url, f"{service}.events")] == ids[:1]
    with pytest.raises(SystemExit):  # replay needs --id or --all
        await dlq_cli.amain(["replay", *base])


async def allow() -> None:
    return None


async def deny() -> None:
    raise HTTPException(status_code=403, detail="missing scope admin:dlq")


def client(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t")


async def test_router_with_allowing_auth(rabbit: Rabbit, service: str) -> None:
    app = FastAPI()
    app.include_router(dlq.dlq_router(service, rabbit.url, allow))
    ids = await put_dead(rabbit.url, service, 3)
    async with client(app) as c:
        r = await c.get("/admin/dlq")
        assert r.status_code == 200
        assert [m["message_id"] for m in r.json()] == ids
        r = await c.get(f"/admin/dlq/{ids[0]}")
        assert r.status_code == 200 and r.json()["body"]["i"] == 0
        assert (await c.get(f"/admin/dlq/{uuid.uuid4()}")).status_code == 404
        r = await c.post(f"/admin/dlq/{ids[0]}/replay")
        assert r.status_code == 200 and r.json() == {"replayed": 1}
        assert (await c.post(f"/admin/dlq/{uuid.uuid4()}/replay")).status_code == 404
        r = await c.delete(f"/admin/dlq/{ids[1]}")
        assert r.status_code == 200 and r.json() == {"purged": 1}
        assert (await c.delete(f"/admin/dlq/{ids[1]}")).status_code == 404
        r = await c.post("/admin/dlq/replay-all")
        assert r.status_code == 200 and r.json() == {"replayed": 1}
        assert (await c.get("/admin/dlq")).json() == []
    assert [m.message_id for m in await drain(rabbit.url, f"{service}.events")] == [
        ids[0],
        ids[2],
    ]


async def test_router_with_denying_auth(rabbit: Rabbit, service: str) -> None:
    app = FastAPI()
    app.include_router(dlq.dlq_router(service, rabbit.url, deny))
    ids = await put_dead(rabbit.url, service, 1)
    calls: list[tuple[str, str]] = [
        ("GET", "/admin/dlq"),
        ("GET", f"/admin/dlq/{ids[0]}"),
        ("POST", f"/admin/dlq/{ids[0]}/replay"),
        ("POST", "/admin/dlq/replay-all"),
        ("DELETE", f"/admin/dlq/{ids[0]}"),
    ]
    async with client(app) as c:
        for method, url in calls:
            r = await c.request(method, url)
            assert r.status_code == 403, (method, url)
    assert [m.message_id for m in await dlq.list_messages(rabbit.url, service)] == ids
