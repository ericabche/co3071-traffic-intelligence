"""Shared fixtures for Person 2 and Person 3 tests.

PostgreSQL tests are opt-in: they require TEST_DATABASE_URL and never fall
back to DATABASE_URL, so a normal test run cannot touch a shared or
application database. Each test uses unique camera ids and removes only the
rows it owns.
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import pytest

from events.schema import TrafficEvent

REPO_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = REPO_ROOT / "storage" / "schema.sql"

_INSERT_EVENT_SQL = """
INSERT INTO events (
    event_id,
    camera_id,
    sequence,
    event_type,
    severity,
    detected_at,
    confidence,
    location,
    processed_at,
    processed_by
) VALUES (
    %s::uuid,
    %s,
    %s,
    %s,
    %s,
    %s::timestamptz,
    %s,
    %s::jsonb,
    %s::timestamptz,
    %s
)
"""


def pytest_configure(config: pytest.Config) -> None:
    # Registered here rather than in a project-level config so root-level
    # invocations such as `PYTHONPATH=app pytest app/tests` recognize it.
    config.addinivalue_line(
        "markers",
        "integration: requires TEST_DATABASE_URL pointing at a disposable "
        "PostgreSQL database",
    )


@pytest.fixture(scope="session")
def schema_sql() -> str:
    return SCHEMA_PATH.read_text(encoding="utf-8")


@pytest.fixture(scope="session")
def test_database_url() -> str:
    dsn = os.environ.get("TEST_DATABASE_URL", "")
    if not dsn.strip():
        pytest.skip(
            "TEST_DATABASE_URL is not set; integration tests require an "
            "explicitly supplied disposable PostgreSQL database"
        )
    return dsn


@pytest.fixture()
def apply_schema(schema_sql: str):
    def _apply(conn) -> None:
        with conn.cursor() as cur:
            cur.execute(schema_sql)

    return _apply


@pytest.fixture()
def test_cameras():
    """Allocate camera ids without requiring a database.

    The db fixture deletes exactly the rows for this list after the test, so a
    unit test can build events without TEST_DATABASE_URL while integration
    tests still clean up only their own rows.
    """

    cameras: list[str] = []

    def _new() -> str:
        camera_id = f"test-{uuid.uuid4()}"
        cameras.append(camera_id)
        return camera_id

    _new.cameras = cameras
    return _new


@pytest.fixture()
def db(test_database_url: str, apply_schema, test_cameras):
    """A disposable-database connection with the schema applied."""

    psycopg = pytest.importorskip("psycopg")
    conn = psycopg.connect(test_database_url, autocommit=True)
    try:
        apply_schema(conn)
        yield conn
    finally:
        # Delete only cameras allocated by this test. The test database is
        # disposable, but cleanup never truncates or drops the shared table.
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM events WHERE camera_id = ANY(%s)",
                    (test_cameras.cameras,),
                )
        finally:
            conn.close()


@pytest.fixture()
def make_event(test_cameras):
    """Build a valid TrafficEvent with a fresh camera and both unique keys."""

    def _make(**overrides) -> TrafficEvent:
        values = {
            "event_id": str(uuid.uuid4()),
            "camera_id": test_cameras(),
            "sequence": 1,
            "event_type": "accident",
            "severity": "low",
            # Deliberately not UTC: round-trip tests must preserve the
            # instant rather than accidentally depending on a +00:00 spelling.
            "detected_at": "2026-01-01T12:00:00+05:30",
            "confidence": 0.5,
            "location": {"lat": 6.9271, "lon": 79.8612},
            "processed_at": "2026-01-01T07:30:00-04:00",
            "processed_by": "worker-test",
        }
        values.update(overrides)
        return TrafficEvent(**values)

    return _make


@pytest.fixture()
def insert_event():
    """Insert a TrafficEvent directly, without going through the sink."""

    pytest.importorskip("psycopg")
    from psycopg.types.json import Jsonb

    def _insert(conn, event: TrafficEvent) -> None:
        with conn.cursor() as cur:
            cur.execute(
                _INSERT_EVENT_SQL,
                (
                    event.event_id,
                    event.camera_id,
                    event.sequence,
                    event.event_type,
                    event.severity,
                    event.detected_at,
                    event.confidence,
                    Jsonb(event.location),
                    event.processed_at,
                    event.processed_by,
                ),
            )

    return _insert
