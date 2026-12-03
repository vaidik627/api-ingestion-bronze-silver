# API Ingestion: Bronze → Silver

A small data pipeline that lands an API's data as immutable files (bronze) and then turns those files into clean, typed tables (silver), with the unglamorous parts done properly: resumable downloads, data contracts, schema drift handling, quarantine for bad rows, and the ability to rebuild everything from the files without calling the API again.

> Original code against a mock source API with synthetic data. It runs on SQLite locally and on PostgreSQL in CI.

## The idea

```
 source API (cursor pagination, flaky, changes its schema)
        |
        v
 BRONZE   immutable files, exactly as received
          bronze/<table>/dt=YYYY-MM-DD/<run>/part-0001.jsonl
          bronze/<table>/runs/<run>/manifest.json   (rows, sha256, cursor, status)
        |
        v   only runs marked "complete" are read
 SILVER   contract check per record
          clean typed row  ->  silver_appointments  (upsert, newest version wins)
          unknown field    ->  kept in `extras`, reported as drift
          bad record       ->  quarantine table with the reason
```

| Problem | What the pipeline does |
|---|---|
| Download crashes halfway | The manifest is rewritten after every part. The next run resumes from the saved cursor and fetches nothing twice |
| Someone edits a bronze file | Every part has a sha256 in its manifest. A mismatch is rejected and reported, never loaded |
| Source adds a field | Loaded into `extras`, counted in `drift_events`, nothing is lost |
| Numbers arrive as strings | Coerced to the contract type and counted as drift |
| Source renames a required field | Affected rows go to quarantine with a clear reason; the run finishes and earlier data is untouched |
| Stale duplicate records | Upsert only applies a row that is as new or newer than the stored one |
| Same file processed twice | `silver_files` records each processed file, so every file is applied exactly once |
| Silver is wrong or the contract changed | `rebuild` drops silver and recreates it from bronze, with zero API calls |

Records are never silently dropped: each one ends up either in silver or in quarantine.

## Try it

```bash
python -m venv .venv && source .venv/bin/activate    # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# terminal 1: a flaky source whose schema you can change
FLAKY_RATE=0.1 uvicorn mock_source.app:app --port 8767

# terminal 2
export DATABASE_URL=sqlite:///demo.db LAKE_DIR=lake SOURCE_URL=http://127.0.0.1:8767
python -m bronzepipe run                                   # day 1: baseline schema
curl -X POST "http://127.0.0.1:8767/admin/version?v=2"     # source adds 'phone', sends strings
curl -X POST "http://127.0.0.1:8767/admin/add?count=10"
python -m bronzepipe run
curl -X POST "http://127.0.0.1:8767/admin/version?v=3"     # 'status' renamed to 'state'
curl -X POST "http://127.0.0.1:8767/admin/add?count=6"
python -m bronzepipe run
python -m bronzepipe report
python -m bronzepipe rebuild                               # silver from bronze only
```

What that prints:

```
day 1  [bronze] 3 part(s), 127 rows, complete=True
       [silver] 117 rows loaded, 4 quarantined

day 2  [bronze] 1 part(s), 11 rows
       [silver] 11 rows loaded, 0 quarantined
         drift: new_field 'phone' x11
         drift: type_coercion 'fee' x5

day 3  [bronze] 1 part(s), 16 rows
       [silver] 0 rows loaded, 16 quarantined          <- breaking change, nothing crashed

report quarantined x16: missing required field 'status'
       quarantined x4:  cannot cast fee='abc' to float
```

On day 3 the 16 quarantined rows are 6 new ones plus 10 from day 2 re-delivered at the watermark (the watermark is inclusive, so rows sharing its timestamp are fetched again). Those 10 were already loaded on day 2 and are untouched.

## Data contract

`bronzepipe/contracts/appointments.json` describes each column: type, required, allowed values, minimum. The silver table is built from it, so adding a table means adding a contract file.

## Tests

```bash
pip install -r requirements-dev.txt
pytest                                                                         # SQLite
TEST_DATABASE_URL=postgresql+psycopg://postgres:postgres@localhost/silver_test pytest   # PostgreSQL
```

CI runs both. The 12 tests start the mock API on a real port and check that:
- bronze files are partitioned with a manifest whose sha256 values match
- an interrupted download resumes from its cursor and never duplicates a row
- the next run is incremental
- the pipeline completes against a source that fails 35% of requests
- bad rows are quarantined and stale duplicates never overwrite the newest version
- running silver twice changes nothing
- additive drift (new field, strings for numbers) is absorbed and reported
- a breaking rename quarantines rows instead of crashing, and leaves earlier data untouched
- a rebuild reproduces silver exactly without a single API call
- a tampered bronze file is rejected

## Notes

- `LocalStorage` stands in for Azure Blob / ADLS / S3. The pipeline only uses a four-method `Storage` interface, so a cloud implementation is a small adapter (not included here).
- A real deployment would run `bronzepipe run` on a schedule (a container job or cron) and alert on a non-zero exit code or a growing quarantine table.

## Layout

```
mock_source/   fake API: cursor pagination, failure injection, schema versions v1-v3
bronzepipe/    storage, source client, ingest (bronze), contracts, silver, db, CLI
tests/         integration tests
```

## License

MIT
