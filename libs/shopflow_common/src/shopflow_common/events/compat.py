"""Backward-compatibility checker for JSON Schema snapshots of events."""

from typing import Any

Schema = dict[str, Any]
_MAX_DEPTH = 20


def _resolve(node: Schema, root: Schema) -> Schema:
    seen = 0
    while "$ref" in node and seen < _MAX_DEPTH:
        ref = node["$ref"]
        if not isinstance(ref, str) or not ref.startswith("#/"):
            break
        target: Any = root
        for part in ref[2:].split("/"):
            target = target[part]
        node = {**{k: v for k, v in node.items() if k != "$ref"}, **target}
        seen += 1
    return node


def _signature(node: Schema, root: Schema) -> frozenset[tuple[Any, ...]]:
    """Comparable shape of a node: set of (type, format) leaves; objects/arrays by kind."""
    node = _resolve(node, root)
    branches = node.get("anyOf") or node.get("oneOf")
    if branches:
        sig: set[tuple[Any, ...]] = set()
        for b in branches:
            sig |= _signature(b, root)
        return frozenset(sig)
    if "enum" in node and "type" not in node:
        return frozenset({("enum",)})
    typ = node.get("type")
    if isinstance(typ, list):
        return frozenset((t, node.get("format")) for t in typ)
    return frozenset({(typ, node.get("format"))})


def _fmt(sig: frozenset[tuple[Any, ...]]) -> str:
    return "|".join(sorted(f"{t}({f})" if f else str(t) for t, f in sig))


def _compare(old: Schema, old_root: Schema, new: Schema, new_root: Schema, path: str) -> list[str]:
    old = _resolve(old, old_root)
    new = _resolve(new, new_root)
    problems: list[str] = []
    old_sig, new_sig = _signature(old, old_root), _signature(new, new_root)
    if old_sig != new_sig:
        return [f"{path or '<root>'}: type changed from {_fmt(old_sig)} to {_fmt(new_sig)}"]

    old_props: Schema = old.get("properties", {})
    new_props: Schema = new.get("properties", {})
    old_required = set(old.get("required", []))
    new_required = set(new.get("required", []))
    for name, old_prop in old_props.items():
        here = f"{path}.{name}" if path else name
        if name not in new_props:
            problems.append(f"{here}: property removed")
            continue
        problems += _compare(old_prop, old_root, new_props[name], new_root, here)
    for name in sorted(new_required - old_required):
        here = f"{path}.{name}" if path else name
        if name in old_props:
            problems.append(f"{here}: property became required")
        else:
            problems.append(f"{here}: new property is required")

    if "items" in old and isinstance(old["items"], dict):
        if "items" not in new or not isinstance(new["items"], dict):
            problems.append(f"{path}[]: array items schema removed")
        else:
            problems += _compare(old["items"], old_root, new["items"], new_root, f"{path}[]")
    return problems


def check_compatible(old: Schema, new: Schema) -> list[str]:
    """Return human-readable breaking changes going from `old` to `new`."""
    return _compare(old, old, new, new, "")
