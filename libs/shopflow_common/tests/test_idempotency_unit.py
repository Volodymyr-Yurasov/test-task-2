import json

import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
from shopflow_common.idempotency import (
    IdempotencyContext,
    InProgress,
    Mismatch,
    New,
    Replay,
    begin_result_to_response,
    idempotency_context,
    idempotency_tables,
    request_hash,
)
from sqlalchemy import MetaData

pytestmark = pytest.mark.unit


def test_request_hash_ignores_json_key_order_and_whitespace() -> None:
    a = json.dumps({"a": 1, "b": [1, 2], "c": "é"}).encode()
    b = b'{ "c":"\xc3\xa9",\n "b": [1,2], "a": 1 }'
    assert request_hash("POST", "/orders", a) == request_hash("POST", "/orders", b)
    assert len(request_hash("POST", "/orders", a)) == 64


def test_request_hash_differs_for_body_path_and_method() -> None:
    base = request_hash("POST", "/orders", b'{"a":1}')
    assert base != request_hash("POST", "/orders", b'{"a":2}')
    assert base != request_hash("POST", "/other", b'{"a":1}')
    assert base != request_hash("PUT", "/orders", b'{"a":1}')


def test_request_hash_handles_non_json_body() -> None:
    assert request_hash("POST", "/x", b"not json") == request_hash("POST", "/x", b"not json")
    assert request_hash("POST", "/x", b"not json") != request_hash("POST", "/x", b"not jsom")


def test_tables_are_registered_once_with_composite_pk() -> None:
    md = MetaData()
    t = idempotency_tables(md)
    assert idempotency_tables(md).keys is t.keys
    assert [c.name for c in t.keys.primary_key.columns] == ["principal", "key"]


def _app(result_factory: object) -> TestClient:
    app = FastAPI()

    @app.post("/echo")
    async def echo(ctx: IdempotencyContext = Depends(idempotency_context)):  # type: ignore[no-untyped-def]  # noqa: B008
        resp = begin_result_to_response(result_factory(ctx))  # type: ignore[operator]
        return resp if resp is not None else {"key": ctx.key, "hash": ctx.request_hash}

    return TestClient(app)


def test_missing_or_empty_or_long_key_is_400() -> None:
    c = _app(lambda ctx: New())
    for headers in ({}, {"Idempotency-Key": ""}, {"Idempotency-Key": "k" * 256}):
        r = c.post("/echo", json={"a": 1}, headers=headers)
        assert r.status_code == 400
    assert c.post("/echo", json={}).json() == {"detail": "Idempotency-Key header is required"}
    assert c.post("/echo", json={}, headers={"Idempotency-Key": "k" * 255}).status_code == 200


def test_new_proceeds_and_context_hash_is_canonical() -> None:
    c = _app(lambda ctx: New())
    r1 = c.post("/echo", content=b'{"a":1,"b":2}', headers={"Idempotency-Key": "k"})
    r2 = c.post("/echo", content=b'{ "b":2, "a":1 }', headers={"Idempotency-Key": "k"})
    assert (
        r1.json()
        == r2.json()
        == {
            "key": "k",
            "hash": request_hash("POST", "/echo", b'{"a":1,"b":2}'),
        }
    )


def test_replay_response_has_header_and_stored_status() -> None:
    c = _app(lambda ctx: Replay(status=201, body={"id": "x"}))
    r = c.post("/echo", json={}, headers={"Idempotency-Key": "k"})
    assert r.status_code == 201
    assert r.json() == {"id": "x"}
    assert r.headers["Idempotent-Replayed"] == "true"


def test_mismatch_is_422_and_in_progress_is_409_retry_after() -> None:
    r = _app(lambda ctx: Mismatch()).post("/echo", json={}, headers={"Idempotency-Key": "k"})
    assert r.status_code == 422
    assert r.json() == {"detail": "Idempotency-Key reused with a different request body"}
    r = _app(lambda ctx: InProgress()).post("/echo", json={}, headers={"Idempotency-Key": "k"})
    assert r.status_code == 409
    assert r.headers["Retry-After"] == "1"
