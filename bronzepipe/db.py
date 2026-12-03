"""Silver schema (built from the contracts) and a portable upsert."""
from __future__ import annotations

from sqlalchemy import Column, Float, Integer, MetaData, String, Table, Text, create_engine
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.engine import Engine

from .contracts import available_tables, load_contract

metadata = MetaData()
TYPES = {"str": lambda: String(255), "float": lambda: Float, "timestamp": lambda: String(32)}

# Which bronze files have been turned into silver rows (exactly once each).
silver_files = Table(
    "silver_files", metadata,
    Column("key", String(255), primary_key=True),
    Column("sha256", String(64), nullable=False),
    Column("rows", Integer, nullable=False),
    Column("quarantined", Integer, nullable=False),
    Column("processed_at", String(32), nullable=False),
)
quarantine = Table(
    "quarantine", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("file_key", String(255), nullable=False),
    Column("line_no", Integer, nullable=False),
    Column("reason", Text, nullable=False),
    Column("payload", Text, nullable=False),
    Column("created_at", String(32), nullable=False),
)
drift_events = Table(
    "drift_events", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("run_at", String(32), nullable=False),
    Column("table_name", String(64), nullable=False),
    Column("kind", String(32), nullable=False),
    Column("field", String(64), nullable=False),
    Column("count", Integer, nullable=False),
)


def silver_table(name: str) -> Table:
    key = f"silver_{name}"
    if key in metadata.tables:
        return metadata.tables[key]
    contract = load_contract(name)
    columns = [
        Column(col, TYPES[spec["type"]](), primary_key=(col == contract["primary_key"]))
        for col, spec in contract["columns"].items()
    ]
    columns += [Column("extras", Text), Column("source_file", String(255)), Column("loaded_at", String(32))]
    return Table(key, metadata, *columns)


def init_db(engine: Engine) -> None:
    for name in available_tables():
        silver_table(name)
    metadata.create_all(engine)


def make_engine(url: str) -> Engine:
    kwargs = {"connect_args": {"timeout": 30}} if url.startswith("sqlite") else {"pool_pre_ping": True}
    return create_engine(url, **kwargs)


def upsert_newer(conn, table: Table, rows: list[dict], key: str, version_col: str) -> None:
    """INSERT ... ON CONFLICT DO UPDATE, but only when the incoming row is not older."""
    if not rows:
        return
    insert = {"postgresql": postgresql.insert, "sqlite": sqlite.insert}[conn.dialect.name]
    stmt = insert(table).values(rows)
    update = {c.name: stmt.excluded[c.name] for c in table.columns if c.name != key}
    conn.execute(stmt.on_conflict_do_update(
        index_elements=[key], set_=update, where=table.c[version_col] <= stmt.excluded[version_col]))
