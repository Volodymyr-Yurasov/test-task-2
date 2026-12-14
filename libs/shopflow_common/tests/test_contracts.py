import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel, ConfigDict, ValidationError
from shopflow_common.events import registry
from shopflow_common.events.compat import check_compatible
from shopflow_common.events.envelope import EventEnvelope
from shopflow_common.events.export import (
    contracts_dir,
    envelope_schema,
    export_all,
    snapshot_name,
)
from shopflow_common.events.orders import OrderConfirmedV1

pytestmark = pytest.mark.unit


def _snapshot_files() -> dict[Path, tuple[str, int]]:
    out: dict[Path, tuple[str, int]] = {}
    for path in sorted(contracts_dir().glob("*.json")):
        stem, _, ver = path.stem.rpartition(".v")
        out[path] = (stem, int(ver))
    return out


def test_contracts_backward_compatible() -> None:
    problems: list[str] = []
    snapshots = _snapshot_files()
    for path, key in snapshots.items():
        if key not in registry.EVENTS:
            problems.append(f"{path.name}: snapshot has no registered model")
    for key in registry.EVENTS:
        path = contracts_dir() / snapshot_name(*key)
        if not path.exists():
            problems.append(f"{key}: no snapshot, run `make contracts` to create it")
            continue
        old = json.loads(path.read_text())
        problems += [f"{path.name}: {p}" for p in check_compatible(old, envelope_schema(*key))]
    assert problems == []


def _schema(props: dict[str, Any], required: list[str], **extra: Any) -> dict[str, Any]:
    return {"type": "object", "properties": props, "required": required, **extra}


def test_compat_checker_detects_breaking_change() -> None:
    old = _schema({"a": {"type": "string"}, "b": {"type": "integer"}}, ["a"])
    assert check_compatible(old, old) == []

    removed = _schema({"a": {"type": "string"}}, ["a"])
    assert check_compatible(old, removed) == ["b: property removed"]

    retyped = _schema({"a": {"type": "integer"}, "b": {"type": "integer"}}, ["a"])
    assert check_compatible(old, retyped) == ["a: type changed from string to integer"]

    required = _schema({"a": {"type": "string"}, "b": {"type": "integer"}}, ["a", "b"])
    assert check_compatible(old, required) == ["b: property became required"]

    uuid_to_str = check_compatible(
        _schema({"a": {"type": "string", "format": "uuid"}}, ["a"]),
        _schema({"a": {"type": "string"}}, ["a"]),
    )
    assert uuid_to_str == ["a: type changed from string(uuid) to string"]


def test_compat_checker_resolves_nested_refs_and_items() -> None:
    def build(qty_type: str) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": {"lines": {"type": "array", "items": {"$ref": "#/$defs/Line"}}},
            "required": ["lines"],
            "$defs": {"Line": _schema({"qty": {"type": qty_type}}, ["qty"])},
        }

    assert check_compatible(build("integer"), build("integer")) == []
    problems = check_compatible(build("integer"), build("string"))
    assert problems == ["lines[].qty: type changed from integer to string"]

    arr_old = _schema({"xs": {"type": "array", "items": {"type": "integer"}}}, [])
    arr_new = _schema({"xs": {"type": "array", "items": {"type": "string"}}}, [])
    assert check_compatible(arr_old, arr_new) == ["xs[]: type changed from integer to string"]


def test_adding_optional_property_is_compatible() -> None:
    old = _schema({"a": {"type": "string"}}, ["a"])
    new = _schema({"a": {"type": "string"}, "extra": {"type": "string"}}, ["a"])
    assert check_compatible(old, new) == []


def test_routing_key_and_registry() -> None:
    assert registry.routing_key("order.confirmed", 1) == "order.confirmed.v1"
    assert set(registry.EVENTS) == {
        ("order.created", 1),
        ("order.confirmed", 1),
        ("order.cancelled", 1),
        ("reservation.expired", 1),
        ("payment.refunded", 1),
        ("payment.callback", 1),
    }


def _confirmed_envelope() -> EventEnvelope[OrderConfirmedV1]:
    return EventEnvelope[OrderConfirmedV1](
        type="order.confirmed",
        version=1,
        aggregate_id=uuid.uuid4(),
        aggregate_seq=3,
        producer="orders",
        payload=OrderConfirmedV1(
            order_id=uuid.uuid4(),
            user_id=uuid.uuid4(),
            total_cents=500,
            reservation_id=uuid.uuid4(),
            payment_id=uuid.uuid4(),
        ),
    )


def test_envelope_defaults_and_parse_roundtrip() -> None:
    env = _confirmed_envelope()
    assert env.message_id.version == 7
    assert env.occurred_at.tzinfo is not None
    assert env.occurred_at.utcoffset() == UTC.utcoffset(datetime.now(UTC))

    raw = env.model_dump_json().encode()
    parsed = registry.parse_envelope(raw)
    assert isinstance(parsed.payload, OrderConfirmedV1)
    assert parsed == env
    assert registry.parse_envelope(json.loads(raw)) == env


def test_parse_envelope_rejects_unknown_and_extra() -> None:
    data = json.loads(_confirmed_envelope().model_dump_json())
    with pytest.raises(registry.UnknownEventError):
        registry.parse_envelope({**data, "type": "nope.x"})
    with pytest.raises(registry.UnknownEventError):
        registry.parse_envelope({**data, "version": 9})
    data["payload"]["surprise"] = 1
    with pytest.raises(ValidationError):
        registry.parse_envelope(data)


def test_export_writes_sorted_snapshots(tmp_path: Path) -> None:
    written = export_all(tmp_path)
    assert len(written) == len(registry.EVENTS)
    text = (tmp_path / "order.confirmed.v1.json").read_text()
    assert text.endswith("}\n")
    assert json.loads(text) == envelope_schema("order.confirmed", 1)
    assert text == json.dumps(json.loads(text), indent=2, sort_keys=True) + "\n"


def _opt_model(qty: dict[str, Any], required: list[str]) -> dict[str, Any]:
    return {
        "type": "object",
        "properties": {"m": {"anyOf": [{"$ref": "#/$defs/M"}, {"type": "null"}]}},
        "required": [],
        "$defs": {"M": _schema({"qty": qty, "z": {"type": "string"}}, required)},
    }


def test_union_branches_are_compared_structurally() -> None:
    old = _opt_model({"type": "integer"}, ["qty"])
    assert check_compatible(old, old) == []
    assert check_compatible(old, _opt_model({"type": "string"}, ["qty"])) == [
        "m.qty: type changed from integer to string"
    ]
    assert check_compatible(old, _opt_model({"type": "integer"}, ["qty", "z"])) == [
        "m.z: property became required"
    ]
    removed = _opt_model({"type": "integer"}, ["qty"])
    del removed["$defs"]["M"]["properties"]["z"]
    assert check_compatible(old, removed) == ["m.z: property removed"]

    narrowed = {**old, "properties": {"m": {"$ref": "#/$defs/M"}}}
    assert check_compatible(old, narrowed) == ["m: union branch removed (null)"]
    widened = {
        **old,
        "properties": {
            "m": {"anyOf": [{"$ref": "#/$defs/M"}, {"type": "null"}, {"type": "string"}]}
        },
    }
    assert check_compatible(old, widened) == []

    arr_old = _schema(
        {"x": {"anyOf": [{"type": "array", "items": {"type": "integer"}}, {"type": "null"}]}}, []
    )
    arr_new = _schema(
        {"x": {"anyOf": [{"type": "array", "items": {"type": "string"}}, {"type": "null"}]}}, []
    )
    assert check_compatible(arr_old, arr_new) == ["x[]: type changed from integer to string"]


def test_const_enum_additional_properties_and_optional() -> None:
    assert check_compatible(
        _schema({"a": {"const": "x"}}, []), _schema({"a": {"const": "y"}}, [])
    ) == ["a: const changed from 'x'"]
    old_enum = _schema({"a": {"type": "string", "enum": ["p", "q"]}}, [])
    assert check_compatible(old_enum, _schema({"a": {"type": "string", "enum": ["p"]}}, [])) == [
        "a: enum value removed 'q'"
    ]
    assert (
        check_compatible(old_enum, _schema({"a": {"type": "string", "enum": ["p", "q", "r"]}}, []))
        == []
    )

    open_ = _schema({"a": {"type": "string"}}, [])
    closed = _schema({"a": {"type": "string"}}, [], additionalProperties=False)
    assert check_compatible(open_, closed) == ["<root>: additionalProperties narrowed to false"]
    assert check_compatible(closed, open_) == []

    req = _schema({"a": {"type": "string"}}, ["a"])
    opt = _schema({"a": {"type": "string"}}, [])
    assert check_compatible(req, opt) == ["a: property became optional"]


def test_recursive_refs_terminate() -> None:
    def tree(t: str) -> dict[str, Any]:
        return {
            "$ref": "#/$defs/Node",
            "$defs": {
                "Node": _schema(
                    {
                        "v": {"type": t},
                        "kids": {"type": "array", "items": {"$ref": "#/$defs/Node"}},
                    },
                    ["v"],
                )
            },
        }

    assert check_compatible(tree("integer"), tree("integer")) == []
    assert check_compatible(tree("integer"), tree("string")) == [
        "v: type changed from integer to string"
    ]


def test_guard_catches_modified_real_payload() -> None:
    snapshot = json.loads((contracts_dir() / snapshot_name("order.confirmed", 1)).read_text())

    class Dropped(BaseModel):
        model_config = ConfigDict(extra="forbid", frozen=True)
        order_id: uuid.UUID
        user_id: uuid.UUID
        total_cents: int
        reservation_id: uuid.UUID

    class Retyped(BaseModel):
        model_config = ConfigDict(extra="forbid", frozen=True)
        order_id: uuid.UUID
        user_id: uuid.UUID
        total_cents: str
        reservation_id: uuid.UUID
        payment_id: uuid.UUID

    dropped = EventEnvelope[Dropped].model_json_schema()
    problems = check_compatible(snapshot, dropped)
    assert "payload.payment_id: property removed" in problems
    retyped = EventEnvelope[Retyped].model_json_schema()
    assert "payload.total_cents: type changed from integer to string" in check_compatible(
        snapshot, retyped
    )


def _union(*branches: dict[str, Any]) -> dict[str, Any]:
    return _schema({"x": {"anyOf": list(branches)}}, [])


def _arr(item: str) -> dict[str, Any]:
    return {"type": "array", "items": {"type": item}}


def _obj(field_type: str) -> dict[str, Any]:
    return _schema({"f": {"type": field_type}}, [])


def test_union_with_same_key_branches() -> None:
    both = _union(_arr("integer"), _arr("string"))
    assert check_compatible(both, both) == []
    changed = _union(_arr("integer"), _arr("boolean"))
    assert check_compatible(both, changed) == ["x[]: type changed from string to boolean"]
    assert check_compatible(_union(_arr("string"), _arr("integer")), both) == []

    objs = _union(_obj("integer"), _obj("string"))
    assert check_compatible(objs, objs) == []
    assert check_compatible(objs, _union(_obj("integer"), _obj("boolean"))) == [
        "x.f: type changed from string to boolean"
    ]
