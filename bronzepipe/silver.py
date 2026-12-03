"""Silver layer: bronze files -> typed, validated rows, with quarantine and drift tracking.

Each bronze file is processed in one transaction and recorded in ``silver_files``,
so it is applied exactly once. Silver can always be rebuilt from bronze without
touching the source API.
"""
from __future__ import annotations

import hashlib
import json
from collections import Counter
from dataclasses import dataclass, field

from sqlalchemy import delete, func, insert, select
from sqlalchemy.engine import Engine

from .contracts import check_row, load_contract
from .db import drift_events, quarantine, silver_files, silver_table, upsert_newer
from .ingest import complete_parts
from .storage import Storage


@dataclass
class SilverResult:
    files: int = 0
    rows: int = 0
    quarantined: int = 0
    integrity_failures: list[str] = field(default_factory=list)
    drift: Counter = field(default_factory=Counter)  # (kind, field) -> count


def process_pending(engine: Engine, storage: Storage, table: str, now: str) -> SilverResult:
    contract = load_contract(table)
    target = silver_table(table)
    pk, version = contract["primary_key"], contract["updated_at_column"]
    result = SilverResult()

    with engine.connect() as conn:
        done = {row.key: row.sha256 for row in conn.execute(select(silver_files.c.key, silver_files.c.sha256))}

    for part in complete_parts(storage, table):
        if part["key"] in done:
            continue
        data = storage.read(part["key"])
        if hashlib.sha256(data).hexdigest() != part["sha256"]:
            result.integrity_failures.append(part["key"])  # bronze was altered: do not trust it
            continue

        good: dict[str, dict] = {}
        bad: list[dict] = []
        notes: Counter = Counter()
        for line_no, line in enumerate(data.decode().splitlines(), start=1):
            try:
                raw = json.loads(line)
            except json.JSONDecodeError:
                bad.append({"file_key": part["key"], "line_no": line_no, "reason": "invalid JSON",
                            "payload": line, "created_at": now})
                continue
            checked = check_row(contract, raw)
            notes.update(checked.notes)
            if checked.error:
                bad.append({"file_key": part["key"], "line_no": line_no, "reason": checked.error,
                            "payload": json.dumps(raw, sort_keys=True), "created_at": now})
                continue
            row = dict(checked.clean, extras=json.dumps(checked.extras, sort_keys=True) if checked.extras else None,
                       source_file=part["key"], loaded_at=now)
            current = good.get(row[pk])
            if current is None or row[version] >= current[version]:  # duplicates inside a file: newest wins
                good[row[pk]] = row

        with engine.begin() as conn:  # one transaction per file
            upsert_newer(conn, target, list(good.values()), pk, version)
            if bad:
                conn.execute(insert(quarantine), bad)
            if notes:
                conn.execute(insert(drift_events), [
                    {"run_at": now, "table_name": table, "kind": kind, "field": name, "count": count}
                    for (kind, name), count in notes.items()])
            conn.execute(insert(silver_files).values(
                key=part["key"], sha256=part["sha256"], rows=len(good), quarantined=len(bad), processed_at=now))
        result.files += 1
        result.rows += len(good)
        result.quarantined += len(bad)
        result.drift.update(notes)
    return result


def rebuild(engine: Engine, storage: Storage, table: str, now: str) -> SilverResult:
    """Throw silver away and rebuild it from bronze alone."""
    target = silver_table(table)
    with engine.begin() as conn:
        conn.execute(delete(target))
        conn.execute(delete(silver_files).where(silver_files.c.key.like(f"bronze/{table}/%")))
        conn.execute(delete(quarantine).where(quarantine.c.file_key.like(f"bronze/{table}/%")))
    return process_pending(engine, storage, table, now)


def drift_report(engine: Engine) -> list[tuple[str, str, str, int]]:
    with engine.connect() as conn:
        query = (select(drift_events.c.table_name, drift_events.c.kind, drift_events.c.field,
                        func.sum(drift_events.c.count))
                 .group_by(drift_events.c.table_name, drift_events.c.kind, drift_events.c.field)
                 .order_by(drift_events.c.table_name, drift_events.c.kind, drift_events.c.field))
        return [tuple(row) for row in conn.execute(query)]
