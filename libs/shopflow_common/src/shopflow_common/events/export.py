"""Write JSON Schema snapshots of every registered event to contracts/events/."""

import json
import os
import sys
from pathlib import Path
from typing import Any

from shopflow_common.events.envelope import EventEnvelope
from shopflow_common.events.registry import EVENTS


def snapshot_name(type: str, version: int) -> str:
    return f"{type}.v{version}.json"


def envelope_schema(type: str, version: int) -> dict[str, Any]:
    model = EVENTS[(type, version)]
    return EventEnvelope[model].model_json_schema()  # type: ignore[valid-type]


def contracts_dir(override: Path | str | None = None) -> Path:
    """contracts/events dir: explicit arg, then SHOPFLOW_CONTRACTS_DIR, then walk up."""
    chosen = override or os.environ.get("SHOPFLOW_CONTRACTS_DIR")
    if chosen:
        return Path(chosen)
    for parent in Path(__file__).resolve().parents:
        if (parent / "contracts").is_dir():
            return parent / "contracts" / "events"
    raise FileNotFoundError("cannot locate repo root (no contracts/ directory found)")


def export_all(target: Path | str | None = None) -> list[Path]:
    out_dir = contracts_dir(target)
    out_dir.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for type_, version in sorted(EVENTS):
        path = out_dir / snapshot_name(type_, version)
        text = json.dumps(envelope_schema(type_, version), indent=2, sort_keys=True) + "\n"
        path.write_text(text)
        written.append(path)
    return written


def main(argv: list[str] | None = None) -> None:
    args = sys.argv[1:] if argv is None else argv
    for path in export_all(args[0] if args else None):
        print(f"wrote {path}")


if __name__ == "__main__":
    main()
