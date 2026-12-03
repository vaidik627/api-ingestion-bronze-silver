import json
import os
import socket
import threading
import time
from contextlib import contextmanager

import pytest
import requests
import uvicorn
from sqlalchemy import select

from bronzepipe.db import init_db, make_engine, metadata, silver_table
from bronzepipe.source import SourceClient
from bronzepipe.storage import LocalStorage
from mock_source.app import SourceConfig, create_app

NOW = "2026-12-01T00:00:00Z"
FAST = {"max_attempts": 8, "backoff_base": 0.001, "backoff_cap": 0.01}


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def run_source(cfg: SourceConfig):
    app = create_app(cfg)
    port = _free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.time() + 10
    while not server.started:
        if time.time() > deadline:
            raise RuntimeError("mock source did not start")
        time.sleep(0.02)
    try:
        yield app, f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        thread.join(timeout=5)


@pytest.fixture
def source():
    return run_source


@pytest.fixture
def storage(tmp_path):
    return LocalStorage(tmp_path / "lake")


@pytest.fixture
def engine(tmp_path):
    """SQLite by default; set TEST_DATABASE_URL to run the same tests on PostgreSQL."""
    engine = make_engine(os.getenv("TEST_DATABASE_URL", f"sqlite:///{tmp_path / 'silver.db'}"))
    init_db(engine)
    metadata.drop_all(engine)
    init_db(engine)
    yield engine
    metadata.drop_all(engine)
    engine.dispose()


def client(url: str) -> SourceClient:
    return SourceClient(url, **FAST)


def silver_rows(engine, table: str = "appointments") -> dict[str, dict]:
    target = silver_table(table)
    with engine.connect() as conn:
        return {row.id: dict(row._mapping) for row in conn.execute(select(target))}


def admin(url: str, path: str, **params) -> dict:
    return requests.post(f"{url}/admin/{path}", params=params, timeout=5).json()


def bronze_lines(storage, table: str = "appointments") -> list[dict]:
    rows = []
    for key in storage.list(f"bronze/{table}/dt="):
        rows += [json.loads(line) for line in storage.read(key).decode().splitlines()]
    return rows
