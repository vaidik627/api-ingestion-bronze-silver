from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timezone

from sqlalchemy import func, select

from .contracts import available_tables
from .db import init_db, make_engine, quarantine
from .ingest import ingest_table
from .silver import drift_report, process_pending, rebuild
from .source import SourceClient
from .storage import LocalStorage


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="bronzepipe", description="API -> bronze files -> silver tables")
    parser.add_argument("--db", default=os.getenv("DATABASE_URL", "sqlite:///silver.db"))
    parser.add_argument("--lake", default=os.getenv("LAKE_DIR", "lake"))
    parser.add_argument("--base-url", default=os.getenv("SOURCE_URL", "http://127.0.0.1:8000"))
    parser.add_argument("command", choices=["ingest", "silver", "run", "rebuild", "report"])
    args = parser.parse_args(argv)

    engine, storage = make_engine(args.db), LocalStorage(args.lake)
    init_db(engine)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    exit_code = 0

    for table in available_tables():
        if args.command in ("ingest", "run"):
            res = ingest_table(storage, SourceClient(args.base_url), table, now)
            print(f"[bronze] {table}: run {res.run_id} {'resumed ' if res.resumed else ''}"
                  f"{res.parts} part(s), {res.rows} rows, complete={res.complete}")
        if args.command in ("silver", "run", "rebuild"):
            res = (rebuild if args.command == "rebuild" else process_pending)(engine, storage, table, now)
            print(f"[silver] {table}: {res.files} file(s), {res.rows} rows loaded, {res.quarantined} quarantined")
            for key in res.integrity_failures:
                print(f"  INTEGRITY FAILURE: {key}")
                exit_code = 1
            for (kind, name), count in sorted(res.drift.items()):
                print(f"  drift: {kind} '{name}' x{count}")

    if args.command == "report":
        print("drift events:")
        for table, kind, name, count in drift_report(engine):
            print(f"  {table:<14}{kind:<24}{name:<12}{count}")
        with engine.connect() as conn:
            for reason, count in conn.execute(
                    select(quarantine.c.reason, func.count()).group_by(quarantine.c.reason).order_by(func.count().desc())):
                print(f"quarantined x{count}: {reason}")
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
