"""Shared fixtures for storage experiment tests.

The tests import the experiment modules from the repository root and the
application modules from ``app/``.  PostgreSQL tests are opt-in through an
explicit ``TEST_DATABASE_URL``; they never fall back to ``DATABASE_URL``.
"""

from __future__ import annotations

import os
import sys
import uuid
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
APP_ROOT = REPO_ROOT / "app"
for path in (str(REPO_ROOT), str(APP_ROOT)):
    if path not in sys.path:
        sys.path.insert(0, path)

SCHEMA_PATH = REPO_ROOT / "storage" / "schema.sql"


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers",
        "integration: requires TEST_DATABASE_URL pointing at a disposable "
        "PostgreSQL database",
    )


@pytest.fixture(scope="session")
def test_database_url() -> str:
    dsn = os.environ.get("TEST_DATABASE_URL", "")
    if not dsn.strip():
        pytest.skip(
            "TEST_DATABASE_URL is not set; storage integration tests require "
            "an explicitly supplied disposable PostgreSQL database"
        )
    return dsn


@pytest.fixture()
def db(test_database_url: str):
    psycopg = pytest.importorskip("psycopg")
    conn = psycopg.connect(test_database_url, autocommit=True)
    schema_sql = SCHEMA_PATH.read_text(encoding="utf-8")
    cameras: list[str] = []
    try:
        with conn.cursor() as cur:
            cur.execute(schema_sql)
        yield conn, cameras
    finally:
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM events WHERE camera_id = ANY(%s)",
                    (cameras,),
                )
        finally:
            conn.close()


@pytest.fixture()
def camera_id():
    return f"storage-test-{uuid.uuid4()}"
