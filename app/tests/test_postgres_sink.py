"""PostgresSink tests: fake-connection units and real-database integration."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from uuid import uuid4

import pytest

psycopg = pytest.importorskip("psycopg")
from psycopg import errors as pg_errors
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from worker.sink import PostgresSink, SinkClosedError, StorageConfigurationError

_COLUMNS = (
    "event_id, camera_id, sequence, event_type, severity, detected_at, "
    "confidence, location, processed_at, processed_by"
)


class FakeCursor:
    def __init__(self, connection: "FakeConnection") -> None:
        self.connection = connection
        self.rowcount = -1

    def __enter__(self) -> "FakeCursor":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        return False

    def execute(self, query, params=None) -> None:
        self.connection.executions.append((query, params))
        if self.connection.execute_error is not None:
            error = self.connection.execute_error
            self.connection.execute_error = None
            raise error
        self.rowcount = self.connection.rowcount

    def fetchall(self):
        return self.connection.rows

    def fetchone(self):
        return self.connection.row


class FakeTransaction:
    def __init__(self, connection: "FakeConnection") -> None:
        self.connection = connection

    def __enter__(self) -> "FakeTransaction":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        if exc_type is None and self.connection.commit_error is not None:
            error = self.connection.commit_error
            self.connection.commit_error = None
            raise error
        return False


class FakeConnection:
    def __init__(
        self,
        *,
        rowcount: int = 1,
        execute_error: BaseException | None = None,
        commit_error: BaseException | None = None,
        rows=None,
        row=None,
    ) -> None:
        self.rowcount = rowcount
        self.execute_error = execute_error
        self.commit_error = commit_error
        self.rows = rows or []
        self.row = row
        self.executions: list[tuple[str, object]] = []
        self.closed = False

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def transaction(self) -> FakeTransaction:
        return FakeTransaction(self)

    def close(self) -> None:
        self.closed = True


def _sink_with_fake_connections(monkeypatch, *connections):
    queue = list(connections)
    connect_calls: list[bool] = []

    def fake_connect(_sink):
        connect_calls.append(True)
        if not queue:
            raise AssertionError("unexpected connection attempt")
        item = queue.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item

    monkeypatch.setattr(PostgresSink, "_connect", fake_connect)
    sink = PostgresSink("postgresql://test-user:secret@localhost:5432/test-db")
    return sink, connect_calls


# --- Fake-connection unit tests -------------------------------------------


def test_write_uses_bound_parameters_and_counts_a_new_row(monkeypatch, make_event):
    fake = FakeConnection(rowcount=1)
    sink, _ = _sink_with_fake_connections(monkeypatch, fake)
    event = make_event()

    assert sink.write(event) is True
    assert (sink.written, sink.duplicates) == (1, 0)

    query, params = fake.executions[0]
    assert "ON CONFLICT DO NOTHING" in query
    assert "ON CONFLICT (" not in query
    assert len(params) == 10
    assert params[0] == event.event_id
    assert params[1] == event.camera_id
    assert params[2] == event.sequence
    assert params[5] == event.detected_at
    assert params[7].obj == event.location
    assert params[8] == event.processed_at
    assert params[9] == event.processed_by


def test_conflict_returns_false_and_counts_a_duplicate(monkeypatch, make_event):
    fake = FakeConnection(rowcount=0)
    sink, _ = _sink_with_fake_connections(monkeypatch, fake)

    assert sink.write(make_event()) is False
    assert (sink.written, sink.duplicates) == (0, 1)


def test_operational_failure_during_execute_reconnects_and_retries_once(
    monkeypatch, make_event
):
    first = FakeConnection(
        execute_error=psycopg.OperationalError("connection lost")
    )
    second = FakeConnection(rowcount=1)
    sink, calls = _sink_with_fake_connections(monkeypatch, first, second)

    assert sink.write(make_event()) is True
    assert len(calls) == 2
    assert first.closed
    assert not second.closed
    assert (sink.written, sink.duplicates) == (1, 0)


def test_second_operational_failure_is_propagated(monkeypatch, make_event):
    first = FakeConnection(
        execute_error=psycopg.OperationalError("first failure")
    )
    second = FakeConnection(
        execute_error=psycopg.OperationalError("second failure")
    )
    sink, calls = _sink_with_fake_connections(monkeypatch, first, second)

    with pytest.raises(psycopg.OperationalError):
        sink.write(make_event())

    assert len(calls) == 2
    assert first.closed
    assert second.closed
    assert (sink.written, sink.duplicates) == (0, 0)


def test_second_operational_failure_during_commit_is_propagated(
    monkeypatch, make_event
):
    first = FakeConnection(
        rowcount=1,
        commit_error=psycopg.OperationalError("first commit failed"),
    )
    second = FakeConnection(
        rowcount=1,
        commit_error=psycopg.OperationalError("second commit failed"),
    )
    sink, calls = _sink_with_fake_connections(monkeypatch, first, second)

    with pytest.raises(psycopg.OperationalError):
        sink.write(make_event())

    assert len(calls) == 2
    assert first.closed
    assert second.closed
    assert (sink.written, sink.duplicates) == (0, 0)


def test_lost_commit_ack_retries_and_counts_the_observed_conflict(
    monkeypatch, make_event
):
    # The first transaction's rowcount was 1, but COMMIT raises. PostgreSQL may
    # already have committed it. The retry then sees ON CONFLICT DO NOTHING
    # and the counters must follow the observed result, not double-count.
    first = FakeConnection(
        rowcount=1,
        commit_error=psycopg.OperationalError("lost commit acknowledgement"),
    )
    second = FakeConnection(rowcount=0)
    sink, calls = _sink_with_fake_connections(monkeypatch, first, second)

    assert sink.write(make_event()) is False
    assert len(calls) == 2
    assert first.closed
    assert (sink.written, sink.duplicates) == (0, 1)


def test_reconnect_failure_propagates_without_counting(monkeypatch, make_event):
    first = FakeConnection(
        execute_error=psycopg.OperationalError("connection lost")
    )
    reconnect_error = psycopg.OperationalError("still unreachable")
    sink, calls = _sink_with_fake_connections(monkeypatch, first, reconnect_error)

    with pytest.raises(psycopg.OperationalError):
        sink.write(make_event())

    assert len(calls) == 2
    assert first.closed
    assert sink._conn is None
    assert (sink.written, sink.duplicates) == (0, 0)

    # close() must tolerate the failed-connection cleanup state, twice.
    sink.close()
    sink.close()


def test_a_later_call_can_reconnect_after_a_failed_write(monkeypatch, make_event):
    first = FakeConnection(
        execute_error=psycopg.OperationalError("connection lost")
    )
    reconnect_error = psycopg.OperationalError("still unreachable")
    later = FakeConnection(rowcount=1)
    sink, calls = _sink_with_fake_connections(
        monkeypatch, first, reconnect_error, later
    )

    with pytest.raises(psycopg.OperationalError):
        sink.write(make_event())

    assert sink.write(make_event()) is True
    assert len(calls) == 3
    assert (sink.written, sink.duplicates) == (1, 0)


def test_constraint_error_is_not_retried_or_counted_and_connection_survives(
    monkeypatch, make_event
):
    fake = FakeConnection(
        rowcount=1,
        execute_error=pg_errors.CheckViolation("bad event type"),
    )
    sink, calls = _sink_with_fake_connections(monkeypatch, fake)

    with pytest.raises(pg_errors.CheckViolation):
        sink.write(make_event())

    assert len(calls) == 1
    assert not fake.closed
    assert (sink.written, sink.duplicates) == (0, 0)

    # The failed transaction rolled back; the connection is not left aborted.
    assert sink.write(make_event()) is True
    assert (sink.written, sink.duplicates) == (1, 0)


def test_close_is_idempotent_and_write_after_close_fails(monkeypatch, make_event):
    fake = FakeConnection(rowcount=1)
    sink, calls = _sink_with_fake_connections(monkeypatch, fake)

    sink.close()
    sink.close()

    assert fake.closed
    with pytest.raises(SinkClosedError):
        sink.write(make_event())
    assert len(calls) == 1


# --- Real PostgreSQL integration tests ------------------------------------

integration = pytest.mark.integration


@pytest.fixture()
def pg_sink_factory(db, test_database_url):
    sinks: list[PostgresSink] = []

    def _new() -> PostgresSink:
        sink = PostgresSink(test_database_url)
        sinks.append(sink)
        return sink

    yield _new

    for sink in sinks:
        sink.close()


@integration
def test_all_ten_fields_round_trip(pg_sink_factory, db, make_event):
    sink = pg_sink_factory()
    event = make_event(
        detected_at="2026-01-01T12:00:00+05:30",
        processed_at="2026-01-01T07:30:00-04:00",
        location={"camera": {"lat": 6.9271, "lon": 79.8612}, "tags": ["a"]},
    )

    assert sink.write(event) is True

    with db.cursor() as cur:
        cur.execute(
            f"SELECT {_COLUMNS} FROM events WHERE event_id = %s::uuid",
            (event.event_id,),
        )
        row = cur.fetchone()

    assert row is not None
    assert str(row[0]) == event.event_id
    assert row[1] == event.camera_id
    assert row[2] == event.sequence
    assert row[3] == event.event_type
    assert row[4] == event.severity
    assert row[5].astimezone(timezone.utc) == datetime.fromisoformat(
        event.detected_at
    ).astimezone(timezone.utc)
    assert row[6] == event.confidence
    assert row[7] == event.location
    assert row[8].astimezone(timezone.utc) == datetime.fromisoformat(
        event.processed_at
    ).astimezone(timezone.utc)
    assert row[9] == event.processed_by


@integration
def test_empty_location_and_null_processing_fields(pg_sink_factory, db, make_event):
    sink = pg_sink_factory()
    event = make_event(location={}, processed_at=None, processed_by=None)

    assert sink.write(event) is True

    with db.cursor() as cur:
        cur.execute(
            "SELECT location, processed_at, processed_by FROM events "
            "WHERE event_id = %s::uuid",
            (event.event_id,),
        )
        row = cur.fetchone()

    assert row == ({}, None, None)


@integration
def test_same_event_twice_returns_true_then_false_with_one_row(
    pg_sink_factory, db, make_event
):
    sink = pg_sink_factory()
    event = make_event()

    assert sink.write(event) is True
    assert sink.write(event) is False
    assert (sink.written, sink.duplicates) == (1, 1)

    with db.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM events WHERE event_id = %s::uuid",
            (event.event_id,),
        )
        assert cur.fetchone()[0] == 1


@integration
def test_separate_sinks_share_deduplication(pg_sink_factory, make_event):
    first = pg_sink_factory()
    second = pg_sink_factory()
    event = make_event()

    assert first.write(event) is True
    assert second.write(event) is False
    assert (first.written, first.duplicates) == (1, 0)
    assert (second.written, second.duplicates) == (0, 1)


@integration
def test_camera_sequence_conflict_does_not_overwrite_the_first_row(
    pg_sink_factory, db, make_event
):
    sink = pg_sink_factory()
    first = make_event(
        confidence=0.2,
        location={"first": True},
        processed_by="worker-first",
    )
    second = make_event(
        camera_id=first.camera_id,
        sequence=first.sequence,
        event_type="wrong_way",
        severity="critical",
        confidence=0.9,
        location={"second": True},
        processed_by="worker-second",
    )

    assert sink.write(first) is True
    assert sink.write(second) is False
    assert (sink.written, sink.duplicates) == (1, 1)

    with db.cursor() as cur:
        cur.execute(
            f"SELECT {_COLUMNS} FROM events WHERE camera_id = %s AND sequence = %s",
            (first.camera_id, first.sequence),
        )
        rows = cur.fetchall()

    assert len(rows) == 1
    row = rows[0]
    assert str(row[0]) == first.event_id
    assert row[3] == first.event_type
    assert row[4] == first.severity
    assert row[6] == first.confidence
    assert row[7] == first.location
    assert row[9] == first.processed_by


@integration
def test_concurrent_connections_racing_the_same_key_insert_exactly_one_row(
    pg_sink_factory, db, make_event
):
    first = pg_sink_factory()
    second = pg_sink_factory()
    event = make_event()
    barrier = threading.Barrier(2)

    def attempt(sink):
        barrier.wait(timeout=5)
        return sink.write(event)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(attempt, [first, second]))

    assert sorted(results) == [False, True]
    assert first.written + second.written == 1
    assert first.duplicates + second.duplicates == 1

    with db.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM events WHERE event_id = %s::uuid",
            (event.event_id,),
        )
        assert cur.fetchone()[0] == 1


@integration
def test_a_new_connection_sees_each_successful_write_immediately(
    pg_sink_factory, db, make_event
):
    sink = pg_sink_factory()
    event = make_event()

    assert sink.write(event) is True

    # db is an independent connection opened before the write; seeing the row
    # here means the sink committed per event rather than batching.
    with db.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM events WHERE event_id = %s::uuid",
            (event.event_id,),
        )
        assert cur.fetchone()[0] == 1


@integration
def test_constraint_error_is_not_a_duplicate_and_later_write_works(
    pg_sink_factory, make_event
):
    sink = pg_sink_factory()
    bad = make_event(event_type="not-a-type")

    with pytest.raises(pg_errors.CheckViolation):
        sink.write(bad)

    assert (sink.written, sink.duplicates) == (0, 0)

    good = make_event()
    assert sink.write(good) is True
    assert (sink.written, sink.duplicates) == (1, 0)


def _dsn_with_search_path(test_database_url: str, schema: str) -> str:
    params = conninfo_to_dict(test_database_url)
    params["options"] = f"-c search_path={schema}"
    return make_conninfo(**params)


@integration
def test_constructor_fails_when_events_table_is_missing(db, test_database_url):
    schema = f"test_empty_{uuid4().hex}"
    with db.cursor() as cur:
        cur.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

    try:
        dsn = _dsn_with_search_path(test_database_url, schema)
        with pytest.raises(StorageConfigurationError, match="events table not found"):
            PostgresSink(dsn)
    finally:
        with db.cursor() as cur:
            cur.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
            )


@integration
def test_constructor_fails_when_existing_table_is_missing_columns(
    db, test_database_url
):
    schema = f"test_incomplete_{uuid4().hex}"
    with db.cursor() as cur:
        cur.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        cur.execute(
            sql.SQL("CREATE TABLE {}.events (event_id uuid PRIMARY KEY)").format(
                sql.Identifier(schema)
            )
        )

    try:
        dsn = _dsn_with_search_path(test_database_url, schema)
        with pytest.raises(
            StorageConfigurationError, match="missing required columns"
        ):
            PostgresSink(dsn)
    finally:
        with db.cursor() as cur:
            cur.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
            )


def test_unreachable_dsn_fails_without_exposing_the_password():
    password = f"secret-{uuid4().hex}"
    dsn = (
        f"postgresql://traffic:{password}@127.0.0.1:1/traffic"
        "?connect_timeout=1"
    )

    with pytest.raises(Exception) as exc:
        PostgresSink(dsn)

    assert password not in str(exc.value)


def test_malformed_dsn_fails_without_exposing_the_password():
    password = f"secret-{uuid4().hex}"
    dsn = f"postgresql://traffic:{password}@[::1/db"

    with pytest.raises(StorageConfigurationError) as exc:
        PostgresSink(dsn)

    assert password not in str(exc.value)
