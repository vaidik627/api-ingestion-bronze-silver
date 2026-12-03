import hashlib
import json
import math

from bronzepipe.ingest import ingest_table
from mock_source.app import SourceConfig

from conftest import NOW, admin, bronze_lines, client


def test_bronze_is_partitioned_with_a_verifiable_manifest(source, storage):
    with source(SourceConfig(now=NOW)) as (app, url):
        result = ingest_table(storage, client(url), "appointments", NOW, page_size=50)

        total = len(app.state.served)
        assert result.complete and result.rows == total
        assert result.parts == math.ceil(total / 50)

        manifest_key = next(k for k in storage.list("bronze/appointments/runs/"))
        manifest = json.loads(storage.read(manifest_key))
        assert manifest["status"] == "complete"
        for part in manifest["parts"]:
            assert "dt=2026-12-01" in part["key"]
            assert hashlib.sha256(storage.read(part["key"])).hexdigest() == part["sha256"]
        assert sum(p["rows"] for p in manifest["parts"]) == total


def test_interrupted_ingest_resumes_from_its_cursor_without_duplicates(source, storage):
    with source(SourceConfig(now=NOW)) as (app, url):
        total = len(app.state.served)
        first = ingest_table(storage, client(url), "appointments", NOW, page_size=50, max_pages=1)
        assert not first.complete and first.rows == 50

        second = ingest_table(storage, client(url), "appointments", "2026-12-01T00:05:00Z", page_size=50)
        assert second.resumed and second.complete
        assert app.state.stats["rows_served"] == total, "pages already saved were not fetched again"

        lines = bronze_lines(storage)
        assert len(lines) == total
        assert len({(r["id"], r["updated_at"]) for r in lines}) == total


def test_next_run_is_incremental(source, storage):
    with source(SourceConfig(now=NOW)) as (app, url):
        ingest_table(storage, client(url), "appointments", NOW)
        served_before = app.state.stats["rows_served"]

        admin(url, "add", count=7)
        second = ingest_table(storage, client(url), "appointments", "2026-12-02T00:00:00Z")

        assert second.complete and 7 <= second.rows <= 9, "new rows plus at most a couple at the watermark"
        assert app.state.stats["rows_served"] - served_before == second.rows


def test_survives_a_flaky_source(source, storage):
    with source(SourceConfig(now=NOW, flaky_rate=0.35)) as (app, url):
        src = client(url)
        result = ingest_table(storage, src, "appointments", NOW, page_size=10)
        assert result.complete and result.rows == len(app.state.served)
        assert src.stats["retries"] > 0
