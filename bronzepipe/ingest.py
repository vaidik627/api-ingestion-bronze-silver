"""Bronze layer: land API data as immutable, partitioned files plus a manifest.

Layout:
  bronze/<table>/dt=YYYY-MM-DD/<run_id>/part-0001.jsonl     the data, exactly as received
  bronze/<table>/runs/<run_id>/manifest.json                parts, row counts, sha256, cursor, status
  state/<table>.json                                        high-water mark for the next run

The manifest is rewritten after every part, so an interrupted run resumes from
its last cursor. Silver only reads runs whose manifest says "complete".
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from .source import SourceClient
from .storage import Storage


@dataclass
class IngestResult:
    run_id: str
    resumed: bool
    parts: int = 0
    rows: int = 0
    complete: bool = False


def _read_json(storage: Storage, key: str):
    return json.loads(storage.read(key)) if storage.exists(key) else None


def _write_json(storage: Storage, key: str, value) -> None:
    storage.write(key, json.dumps(value, indent=2, sort_keys=True).encode())


def _open_run(storage: Storage, table: str):
    for key in storage.list(f"bronze/{table}/runs/"):
        if key.endswith("manifest.json"):
            manifest = _read_json(storage, key)
            if manifest["status"] == "in_progress":
                return key, manifest
    return None, None


def ingest_table(storage: Storage, client: SourceClient, table: str, now: str, *,
                 page_size: int = 50, max_pages: int | None = None) -> IngestResult:
    state_key = f"state/{table}.json"
    watermark = (_read_json(storage, state_key) or {}).get("watermark")

    manifest_key, manifest = _open_run(storage, table)
    resumed = manifest is not None
    if manifest is None:
        run_id = now.replace("-", "").replace(":", "")
        manifest_key = f"bronze/{table}/runs/{run_id}/manifest.json"
        manifest = {"run_id": run_id, "table": table, "status": "in_progress", "dt": now[:10],
                    "since": watermark, "cursor": None, "exhausted": False,
                    "max_updated_at": watermark, "parts": []}
    result = IngestResult(manifest["run_id"], resumed)

    if not manifest["exhausted"]:
        pages = 0
        for rows, next_cursor in client.pages(table, manifest["since"], manifest["cursor"], page_size):
            if rows:
                key = f"bronze/{table}/dt={manifest['dt']}/{manifest['run_id']}/part-{len(manifest['parts']) + 1:04d}.jsonl"
                data = b"".join(json.dumps(r, sort_keys=True).encode() + b"\n" for r in rows)
                storage.write(key, data)
                manifest["parts"].append({"key": key, "rows": len(rows), "sha256": hashlib.sha256(data).hexdigest()})
                newest = max(r.get("updated_at") or "" for r in rows)
                manifest["max_updated_at"] = max(manifest["max_updated_at"] or "", newest) or None
                result.parts += 1
                result.rows += len(rows)
            manifest["cursor"], manifest["exhausted"] = next_cursor, next_cursor is None
            _write_json(storage, manifest_key, manifest)  # the resume point
            pages += 1
            if max_pages and pages >= max_pages and next_cursor:
                return result  # simulated crash: manifest stays "in_progress"

    manifest["status"] = "complete"
    _write_json(storage, manifest_key, manifest)
    _write_json(storage, state_key, {"watermark": manifest["max_updated_at"]})
    result.complete = True
    return result


def complete_parts(storage: Storage, table: str) -> list[dict]:
    """Every part belonging to a completed run, oldest first."""
    parts = []
    for key in storage.list(f"bronze/{table}/runs/"):
        if key.endswith("manifest.json"):
            manifest = _read_json(storage, key)
            if manifest["status"] == "complete":
                parts.extend(manifest["parts"])
    return parts
