"""Backward-compatibility checker for JSON Schema snapshots of events.

Rules (old snapshot -> new schema). Breaking: property removed, type/format
changed, property newly required, required property made optional, const
changed, enum values removed, additionalProperties narrowed, union branch
removed, or any of these inside nested objects, array items or union branches.
Allowed: new optional property, new enum value, new union branch.
"""

from typing import Any

Schema = dict[str, Any]
_MAX_DEPTH = 20
_Seen = set[tuple[str, str]]


def _ref(node: Schema) -> str | None:
    ref = node.get("$ref")
    return ref if isinstance(ref, str) and ref.startswith("#/") else None


def _resolve(node: Schema, root: Schema) -> Schema:
    for _ in range(_MAX_DEPTH):
        ref = _ref(node)
        if ref is None:
            break
        target: Any = root
        for part in ref[2:].split("/"):
            target = target[part]
        node = {**{k: v for k, v in node.items() if k != "$ref"}, **target}
    return node


def _leaf_sig(node: Schema) -> frozenset[tuple[Any, Any]]:
    typ = node.get("type")
    if "enum" in node and typ is None:
        return frozenset({("enum", None)})
    if isinstance(typ, list):
        return frozenset((t, node.get("format")) for t in typ)
    return frozenset({(typ, node.get("format"))})


def _fmt(sig: frozenset[tuple[Any, Any]]) -> str:
    return "|".join(sorted(f"{t}({f})" if f else str(t) for t, f in sig))


def _branches(node: Schema, root: Schema) -> list[Schema] | None:
    resolved = _resolve(node, root)
    found = resolved.get("anyOf") or resolved.get("oneOf")
    return list(found) if found else None


def _branch_key(node: Schema, root: Schema) -> tuple[Any, ...]:
    ref = _ref(node)
    if ref is not None:
        return ("ref", ref)
    return ("sig", _fmt(_leaf_sig(_resolve(node, root))))


def _compare(
    old: Schema, old_root: Schema, new: Schema, new_root: Schema, path: str, seen: _Seen
) -> list[str]:
    where = path or "<root>"
    old_ref, new_ref = _ref(old), _ref(new)
    if old_ref is not None and new_ref is not None:
        if (old_ref, new_ref) in seen:
            return []
        seen = seen | {(old_ref, new_ref)}

    old_br, new_br = _branches(old, old_root), _branches(new, new_root)
    if old_br is not None or new_br is not None:
        old_list = old_br if old_br is not None else [old]
        new_list = new_br if new_br is not None else [new]
        new_by_key: dict[tuple[Any, ...], list[Schema]] = {}
        for b in new_list:
            new_by_key.setdefault(_branch_key(b, new_root), []).append(b)
        problems: list[str] = []
        for branch in old_list:
            key = _branch_key(branch, old_root)
            candidates = new_by_key.get(key, [])
            if not candidates:
                problems.append(f"{where}: union branch removed ({key[1]})")
                continue
            results = [_compare(branch, old_root, c, new_root, path, seen) for c in candidates]
            best = min(range(len(results)), key=lambda i: len(results[i]))
            if not results[best]:
                # Each new branch can satisfy at most one old branch.
                del candidates[best]
            else:
                problems += results[best]
        return problems

    old = _resolve(old, old_root)
    new = _resolve(new, new_root)
    old_sig, new_sig = _leaf_sig(old), _leaf_sig(new)
    if old_sig != new_sig:
        return [f"{where}: type changed from {_fmt(old_sig)} to {_fmt(new_sig)}"]

    problems = []
    if "const" in old and new.get("const", object()) != old["const"]:
        problems.append(f"{where}: const changed from {old['const']!r}")
    if "enum" in old and "enum" in new:
        for value in old["enum"]:
            if value not in new["enum"]:
                problems.append(f"{where}: enum value removed {value!r}")

    old_ap, new_ap = old.get("additionalProperties", True), new.get("additionalProperties", True)
    if old_ap is not False and new_ap is False:
        problems.append(f"{where}: additionalProperties narrowed to false")
    elif isinstance(old_ap, dict):
        if isinstance(new_ap, dict):
            problems += _compare(old_ap, old_root, new_ap, new_root, f"{where}{{}}", seen)
    elif old_ap is True and isinstance(new_ap, dict):
        problems.append(f"{where}: additionalProperties narrowed to a schema")

    old_props: Schema = old.get("properties", {})
    new_props: Schema = new.get("properties", {})
    old_required = set(old.get("required", []))
    new_required = set(new.get("required", []))
    for name, old_prop in old_props.items():
        here = f"{path}.{name}" if path else name
        if name not in new_props:
            problems.append(f"{here}: property removed")
            continue
        problems += _compare(old_prop, old_root, new_props[name], new_root, here, seen)
        if name in old_required and name not in new_required:
            problems.append(f"{here}: property became optional")
    for name in sorted(new_required - old_required):
        here = f"{path}.{name}" if path else name
        if name in old_props:
            problems.append(f"{here}: property became required")
        else:
            problems.append(f"{here}: new property is required")

    if isinstance(old.get("items"), dict):
        if not isinstance(new.get("items"), dict):
            problems.append(f"{path}[]: array items schema removed")
        else:
            problems += _compare(old["items"], old_root, new["items"], new_root, f"{path}[]", seen)
    return problems


def check_compatible(old: Schema, new: Schema) -> list[str]:
    """Return human-readable breaking changes going from `old` to `new`."""
    return _compare(old, old, new, new, "", set())
