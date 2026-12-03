"""Data contracts: validate and normalise a raw record, and describe how it drifted.

A record ends up in one of two places: a clean typed row (possibly with notes
about drift) or quarantine with a reason. It is never silently dropped and never
crashes the run.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path

CONTRACT_DIR = Path(__file__).parent / "contracts"
TIMESTAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


def load_contract(table: str) -> dict:
    return json.loads((CONTRACT_DIR / f"{table}.json").read_text())


def available_tables() -> list[str]:
    return sorted(p.stem for p in CONTRACT_DIR.glob("*.json"))


@dataclass
class Checked:
    clean: dict | None = None
    extras: dict = field(default_factory=dict)
    error: str | None = None
    notes: list[tuple[str, str]] = field(default_factory=list)  # (kind, field)


def _cast(name: str, spec: dict, value):
    """Return (value, coerced?). Raises ValueError with a readable reason."""
    kind = spec["type"]
    if kind == "str":
        if isinstance(value, (dict, list)):
            raise ValueError(f"{name} must be text")
        return str(value), not isinstance(value, str)
    if kind == "float":
        if isinstance(value, bool):
            raise ValueError(f"cannot cast {name}={value!r} to float")
        if isinstance(value, (int, float)):
            return float(value), False
        try:
            return float(str(value).strip()), True
        except ValueError:
            raise ValueError(f"cannot cast {name}={value!r} to float") from None
    if kind == "timestamp":
        if not isinstance(value, str) or not TIMESTAMP.match(value):
            raise ValueError(f"{name}={value!r} is not an ISO timestamp")
        return value, False
    raise ValueError(f"unsupported type {kind}")


def check_row(contract: dict, row: dict) -> Checked:
    result = Checked()
    clean: dict = {}
    for name, spec in contract["columns"].items():
        value = row.get(name)
        if value is None or value == "":
            if spec.get("required"):
                result.error = f"missing required field '{name}'"
                return result
            clean[name] = None
            result.notes.append(("missing_optional_field", name))
            continue
        try:
            clean[name], coerced = _cast(name, spec, value)
        except ValueError as exc:
            result.error = str(exc)
            return result
        if coerced:
            result.notes.append(("type_coercion", name))
        if "allowed" in spec and clean[name] not in spec["allowed"]:
            result.error = f"{name}={clean[name]!r} not in allowed values"
            return result
        if "min" in spec and clean[name] < spec["min"]:
            result.error = f"{name}={clean[name]!r} below minimum {spec['min']}"
            return result
    for name, value in row.items():
        if name not in contract["columns"]:
            result.extras[name] = value
            result.notes.append(("new_field", name))
    result.clean = clean
    return result
