"""Mock source API with synthetic data and controllable schema drift.

Schema versions (switch at runtime with POST /admin/version?v=N):

  v1  baseline
  v2  adds a ``phone`` field; ``fee`` arrives as a string for some rows
  v3  breaking change: ``status`` is renamed to ``state``

Every version also serves a few unusable rows (fee = "abc") and stale duplicate
copies of some records, because real sources do both.
"""
from __future__ import annotations

import base64
import os
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, HTTPException, Query

TS = "%Y-%m-%dT%H:%M:%SZ"


@dataclass
class SourceConfig:
    rows: int = 120
    version: int = 1
    bad_every: int = 25
    dup_every: int = 17
    flaky_rate: float = 0.0
    now: str = ""
    seed: int = 5

    def __post_init__(self) -> None:
        if not self.now:
            self.now = datetime.now(timezone.utc).strftime(TS)


def config_from_env() -> SourceConfig:
    return SourceConfig(
        version=int(os.getenv("SCHEMA_VERSION", "1")),
        flaky_rate=float(os.getenv("FLAKY_RATE", "0.1")),
    )


def _fmt(moment: datetime) -> str:
    return moment.strftime(TS)


def create_app(cfg: SourceConfig | None = None) -> FastAPI:
    cfg = cfg or config_from_env()
    app = FastAPI(title="Mock source API")
    rng = random.Random(cfg.seed)
    now = datetime.strptime(cfg.now, TS).replace(tzinfo=timezone.utc)
    state = {"version": cfg.version, "clock": now}
    stats = {"requests": 0, "rows_served": 0, "injected_503": 0}

    truth: dict[str, dict] = {}   # the real, latest version of every record
    served: list[dict] = []       # what the API returns: truth plus stale copies and bad rows

    def new_row(i: int, updated_at: str, bad: bool = False) -> dict:
        return {
            "id": f"A{i:05d}",
            "patient_id": f"P{rng.randint(1, 40):04d}",
            "status": rng.choice(["booked", "attended", "cancelled"]),
            "starts_at": updated_at,
            "fee": "abc" if bad else round(rng.uniform(20, 300), 2),
            "updated_at": updated_at,
        }

    for i in range(1, cfg.rows + 1):
        stamp = _fmt(now - timedelta(days=rng.randint(0, 60), seconds=rng.randint(0, 86399)))
        row = new_row(i, stamp, bad=i % cfg.bad_every == 0)
        truth[row["id"]] = row
        served.append(row)
        if i % cfg.dup_every == 0:  # an older copy of the same record, with different content
            older = dict(row, status="booked", updated_at=_fmt(datetime.strptime(stamp, TS) - timedelta(days=1)))
            served.append(older)

    app.state.truth, app.state.served, app.state.stats = truth, served, stats
    app.state.bad_ids = {r["id"] for r in served if r["fee"] == "abc"}

    def render(row: dict) -> dict:
        out = dict(row)
        version = state["version"]
        if version >= 2:
            out["phone"] = "07" + row["id"][-9:].rjust(9, "0")
            if int(row["id"][1:]) % 2 == 1 and isinstance(row["fee"], float):
                out["fee"] = f"{row['fee']:.2f}"  # numbers sent as strings
        if version >= 3:
            out["state"] = out.pop("status")
        return out

    @app.get("/health")
    def health() -> dict:
        return {"ok": True}

    @app.post("/admin/version")
    def set_version(v: int) -> dict:
        state["version"] = v
        return {"version": v}

    @app.post("/admin/add")
    def add(count: int = 5) -> dict:
        state["clock"] += timedelta(hours=1)
        stamp = _fmt(state["clock"])
        base = len(truth)
        for i in range(1, count + 1):
            row = new_row(base + i, stamp)
            truth[row["id"]] = row
            served.append(row)
        return {"added": count, "updated_at": stamp}

    @app.get("/v1/{table}")
    def rows(
        table: str,
        updated_since: str | None = None,
        cursor: str | None = None,
        limit: int = Query(50, ge=1, le=200),
    ) -> dict:
        stats["requests"] += 1
        if rng.random() < cfg.flaky_rate:
            stats["injected_503"] += 1
            raise HTTPException(503, "temporarily_unavailable")
        if table != "appointments":
            raise HTTPException(404, "unknown_table")
        matching = [r for r in served if updated_since is None or r["updated_at"] >= updated_since]
        matching.sort(key=lambda r: (r["updated_at"], r["id"]))
        offset = int(base64.urlsafe_b64decode(cursor.encode()).decode()) if cursor else 0
        chunk = matching[offset : offset + limit]
        stats["rows_served"] += len(chunk)
        more = offset + limit < len(matching)
        next_cursor = base64.urlsafe_b64encode(str(offset + limit).encode()).decode() if more else None
        return {"data": [render(r) for r in chunk], "next_cursor": next_cursor}

    return app


app = create_app()
