"""Schema contract tests against a real disposable PostgreSQL database."""

from __future__ import annotations

import pytest

psycopg = pytest.importorskip("psycopg")
from psycopg import errors as pg_errors

from events.schema import EVENT_TYPES, SEVERITIES

pytestmark = pytest.mark.integration


_EXPECTED_COLUMNS = {
    "event_id": ("uuid", "NO"),
    "camera_id": ("text", "NO"),
    "sequence": ("bigint", "NO"),
    "event_type": ("text", "NO"),
    "severity": ("text", "NO"),
    "detected_at": ("timestamp with time zone", "NO"),
    "confidence": ("double precision", "NO"),
    "location": ("jsonb", "NO"),
    "processed_at": ("timestamp with time zone", "YES"),
    "processed_by": ("text", "YES"),
}


def test_schema_has_exactly_the_contract_columns(db):
    with db.cursor() as cur:
        cur.execute(
            """
            SELECT column_name, data_type, is_nullable, column_default
            FROM information_schema.columns
            WHERE table_schema = current_schema()
              AND table_name = 'events'
            """
        )
        actual = {row[0]: row[1:] for row in cur.fetchall()}

    assert set(actual) == set(_EXPECTED_COLUMNS), (
        "events must have exactly the ten TrafficEvent columns, with no run id"
    )
    for name, (data_type, is_nullable) in _EXPECTED_COLUMNS.items():
        assert actual[name][0] == data_type, name
        assert actual[name][1] == is_nullable, name

    location_default = actual["location"][2]
    assert location_default is not None
    assert "jsonb" in location_default
    assert "{}" in location_default


def test_schema_applies_twice_and_preserves_existing_rows(
    db, make_event, insert_event, apply_schema
):
    event = make_event()
    insert_event(db, event)

    apply_schema(db)
    apply_schema(db)

    with db.cursor() as cur:
        cur.execute(
            "SELECT count(*), min(camera_id) FROM events WHERE event_id = %s::uuid",
            (event.event_id,),
        )
        count, camera_id = cur.fetchone()

    assert count == 1
    assert camera_id == event.camera_id


def test_both_unique_keys_are_enforced(db, make_event, insert_event):
    first = make_event()
    insert_event(db, first)

    duplicate_id = make_event(event_id=first.event_id)
    with pytest.raises(pg_errors.UniqueViolation) as exc:
        insert_event(db, duplicate_id)
    assert exc.value.diag.constraint_name == "events_pkey"

    duplicate_pair = make_event(
        camera_id=first.camera_id, sequence=first.sequence
    )
    with pytest.raises(pg_errors.UniqueViolation) as exc:
        insert_event(db, duplicate_pair)
    assert exc.value.diag.constraint_name == "events_camera_id_sequence_key"


def test_secondary_indexes_exist_without_redundant_event_id_unique(db):
    with db.cursor() as cur:
        cur.execute(
            """
            SELECT indexname, indexdef
            FROM pg_indexes
            WHERE schemaname = current_schema()
              AND tablename = 'events'
            """
        )
        indexes = dict(cur.fetchall())

    expected = {
        "events_detected_at_idx": "(detected_at)",
        "events_event_type_severity_idx": "(event_type, severity)",
        "events_processed_by_idx": "(processed_by)",
    }
    for name, key in expected.items():
        assert name in indexes, f"missing index {name}"
        assert key in indexes[name], indexes[name]

    # The primary key supplies event_id uniqueness. A second unique index on
    # the same column would be redundant.
    event_id_unique_indexes = [
        definition
        for definition in indexes.values()
        if "UNIQUE INDEX" in definition and "(event_id)" in definition
    ]
    assert len(event_id_unique_indexes) == 1
    assert "events_pkey" in event_id_unique_indexes[0]


def test_event_type_check_mirrors_python_tuple(db, make_event, insert_event):
    for event_type in EVENT_TYPES:
        insert_event(db, make_event(event_type=event_type))

    with pytest.raises(pg_errors.CheckViolation) as exc:
        insert_event(db, make_event(event_type="unexpected"))
    assert exc.value.diag.constraint_name == "events_event_type_check"


def test_severity_check_mirrors_python_tuple(db, make_event, insert_event):
    for severity in SEVERITIES:
        insert_event(db, make_event(severity=severity))

    with pytest.raises(pg_errors.CheckViolation) as exc:
        insert_event(db, make_event(severity="unexpected"))
    assert exc.value.diag.constraint_name == "events_severity_check"


def test_empty_camera_id_is_rejected(db, make_event, insert_event):
    with pytest.raises(pg_errors.CheckViolation) as exc:
        insert_event(db, make_event(camera_id=""))
    assert exc.value.diag.constraint_name == "events_camera_id_not_empty_check"


def test_confidence_boundaries_are_inclusive_and_out_of_range_rejected(
    db, make_event, insert_event
):
    insert_event(db, make_event(confidence=0.0))
    insert_event(db, make_event(confidence=1.0))

    for bad in (-0.001, 1.001):
        with pytest.raises(pg_errors.CheckViolation) as exc:
            insert_event(db, make_event(confidence=bad))
        assert exc.value.diag.constraint_name == "events_confidence_check"


def test_location_default_and_null_processing_fields(db, make_event):
    event = make_event()
    with db.cursor() as cur:
        cur.execute(
            """
            INSERT INTO events (
                event_id, camera_id, sequence, event_type, severity,
                detected_at, confidence
            ) VALUES (
                %s::uuid, %s, %s, %s, %s, %s::timestamptz, %s
            )
            """,
            (
                event.event_id,
                event.camera_id,
                event.sequence,
                event.event_type,
                event.severity,
                event.detected_at,
                event.confidence,
            ),
        )
        cur.execute(
            """
            SELECT location, processed_at, processed_by
            FROM events
            WHERE event_id = %s::uuid
            """,
            (event.event_id,),
        )
        location, processed_at, processed_by = cur.fetchone()

    assert location == {}
    assert processed_at is None
    assert processed_by is None
