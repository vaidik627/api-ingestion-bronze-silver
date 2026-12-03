import json

from sqlalchemy import func, select

from bronzepipe.contracts import check_row, load_contract
from bronzepipe.db import drift_events, quarantine
from bronzepipe.ingest import ingest_table
from bronzepipe.silver import drift_report, process_pending, rebuild
from mock_source.app import SourceConfig

from conftest import NOW, admin, client, silver_rows


def load(engine, storage, url, now=NOW):
    ingest_table(storage, client(url), "appointments", now)
    return process_pending(engine, storage, "appointments", now)


def test_clean_rows_load_typed_and_bad_rows_are_quarantined(source, storage, engine):
    with source(SourceConfig(now=NOW)) as (app, url):
        result = load(engine, storage, url)

        rows = silver_rows(engine)
        bad = app.state.bad_ids
        assert set(rows) == set(app.state.truth) - bad
        assert result.quarantined == len(bad) >= 4
        assert all(isinstance(r["fee"], float) for r in rows.values())

        with engine.connect() as conn:
            reasons = [r.reason for r in conn.execute(select(quarantine.c.reason))]
        assert all("fee" in reason and "float" in reason for reason in reasons)


def test_stale_duplicates_never_overwrite_the_newest_version(source, storage, engine):
    with source(SourceConfig(now=NOW)) as (app, url):
        load(engine, storage, url)
        rows = silver_rows(engine)
        stale_ids = [i for i in rows if len([r for r in app.state.served if r["id"] == i]) > 1]
        assert stale_ids, "the mock source should serve stale duplicates"
        for record_id in stale_ids:
            assert rows[record_id]["updated_at"] == app.state.truth[record_id]["updated_at"]
            assert rows[record_id]["status"] == app.state.truth[record_id]["status"]


def test_silver_is_idempotent(source, storage, engine):
    with source(SourceConfig(now=NOW)) as (app, url):
        load(engine, storage, url)
        before = silver_rows(engine)
        again = process_pending(engine, storage, "appointments", "2026-12-01T01:00:00Z")
        assert again.files == 0 and again.rows == 0
        assert silver_rows(engine) == before


def test_additive_drift_is_absorbed_and_reported(source, storage, engine):
    """v2 adds a field and sends numbers as strings. Nothing is lost, everything is reported."""
    with source(SourceConfig(now=NOW)) as (app, url):
        load(engine, storage, url)
        loaded_before = len(silver_rows(engine))

        admin(url, "version", v=2)
        admin(url, "add", count=10)
        result = load(engine, storage, url, "2026-12-02T00:00:00Z")

        rows = silver_rows(engine)
        assert len(rows) >= loaded_before + 10
        assert result.quarantined == 0
        assert result.drift[("new_field", "phone")] >= 10
        assert result.drift[("type_coercion", "fee")] > 0
        new_id = max(rows)
        assert isinstance(rows[new_id]["fee"], float)
        assert "phone" in json.loads(rows[new_id]["extras"])
        assert ("appointments", "new_field", "phone") in {(t, k, f) for t, k, f, _ in drift_report(engine)}


def test_breaking_drift_quarantines_instead_of_crashing(source, storage, engine):
    """v3 renames status to state. Affected rows are quarantined with a clear reason."""
    with source(SourceConfig(now=NOW)) as (app, url):
        load(engine, storage, url)
        good_before = silver_rows(engine)

        admin(url, "version", v=3)
        admin(url, "add", count=6)
        result = load(engine, storage, url, "2026-12-02T00:00:00Z")

        assert result.quarantined >= 6
        with engine.connect() as conn:
            reasons = {r.reason for r in conn.execute(select(quarantine.c.reason))}
        assert "missing required field 'status'" in reasons
        assert {k: v for k, v in silver_rows(engine).items() if k in good_before} == good_before, \
            "rows loaded earlier are untouched"


def test_rebuild_from_bronze_matches_and_never_calls_the_api(source, storage, engine):
    with source(SourceConfig(now=NOW)) as (app, url):
        load(engine, storage, url)
        admin(url, "version", v=2)
        admin(url, "add", count=5)
        load(engine, storage, url, "2026-12-02T00:00:00Z")

        def snapshot():
            return {k: {c: v for c, v in row.items() if c != "loaded_at"} for k, row in silver_rows(engine).items()}

        before = snapshot()
        requests_before = app.state.stats["requests"]
        result = rebuild(engine, storage, "appointments", "2026-12-03T00:00:00Z")

        assert snapshot() == before
        assert app.state.stats["requests"] == requests_before
        assert result.files > 0


def test_tampered_bronze_file_is_rejected(source, storage, engine):
    with source(SourceConfig(now=NOW)) as (app, url):
        ingest_table(storage, client(url), "appointments", NOW, page_size=50)
        target = next(k for k in storage.list("bronze/appointments/dt=") if k.endswith("part-0002.jsonl"))
        storage.write(target, storage.read(target).replace(b"booked", b"hacked"))

        result = process_pending(engine, storage, "appointments", NOW)
        assert result.integrity_failures == [target]
        assert result.files == len(storage.list("bronze/appointments/dt=")) - 1
        assert not any(r["status"] == "hacked" for r in silver_rows(engine).values())


def test_contract_unit_cases():
    contract = load_contract("appointments")
    base = {"id": "A1", "patient_id": "P1", "status": "booked", "starts_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:00:00Z"}
    assert check_row(contract, {**base, "fee": 12}).clean["fee"] == 12.0
    assert check_row(contract, {**base, "fee": "12.50"}).notes == [("type_coercion", "fee")]
    assert "not in allowed" in check_row(contract, {**base, "status": "weird"}).error
    assert "below minimum" in check_row(contract, {**base, "fee": -1}).error
    assert "ISO timestamp" in check_row(contract, {**base, "starts_at": "yesterday"}).error
    assert check_row(contract, base).clean["fee"] is None
