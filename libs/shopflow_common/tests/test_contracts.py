import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError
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
    known = set(snapshots.values())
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
    assert known or registry.EVENTS
    assert problems == []


def _schema(props: dict[str, Any], required: list[str], **extra: Any) -> dict[str, Any]:
    return {"type": "object", "properties": props, "required": required, **extra}


def test_compat_checker_detects_breaking_change() -> None:
    old = _schema({"a": {"type": "string"}, "b": {"type": "integer"}}, ["a"])
    assert check_compatible(old, old) == []

    removed = _schema({"a": {"type": "string"}}, ["a"])
    assert any("b" in p and "removed" in p for p in check_compatible(old, removed))

    retyped = _schema({"a": {"type": "integer"}, "b": {"type": "integer"}}, ["a"])
    assert any("a" in p and "type" in p for p in check_compatible(old, retyped))

    required = _schema({"a": {"type": "string"}, "b": {"type": "integer"}}, ["a", "b"])
    assert any("b" in p and "required" in p for p in check_compatible(old, required))

    uuid_to_str = check_compatible(
        _schema({"a": {"type": "string", "format": "uuid"}}, ["a"]),
        _schema({"a": {"type": "string"}}, ["a"]),
    )
    assert uuid_to_str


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
    assert any("lines" in p and "qty" in p for p in problems)

    arr_old = _schema({"xs": {"type": "array", "items": {"type": "integer"}}}, [])
    arr_new = _schema({"xs": {"type": "array", "items": {"type": "string"}}}, [])
    assert check_compatible(arr_old, arr_new)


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
