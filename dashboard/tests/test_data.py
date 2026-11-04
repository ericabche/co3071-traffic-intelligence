"""Event-query tests: parameterization, filters, bounds and failure states."""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

import pytest

from dashboard.data import (
    MAX_RECENT_EVENTS,
    DataUnavailable,
    DatabaseNotConfigured,
    EventFilters,
    build_where,
    endpoint_label,
    fetch_event_summary,
    read_only_connection,
    safe_error_message,
)

BASE = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
SECRET_DSN = "postgresql://postgres:supersecret@127.0.0.1:1/nope"


def test_build_where_uses_bound_parameters():
    injection = "camera' OR 1=1 --"
    where, params = build_where(
        EventFilters(
            since=BASE,
            until=BASE + timedelta(hours=1),
            event_types=("accident",),
            severities=("high",),
            camera_id=injection,
            processed_by="worker-1",
        )
    )
    assert injection not in where
    assert "worker-1" not in where
    assert where.count("%s") == 6
    assert params == [
        BASE,
        BASE + timedelta(hours=1),
        ["accident"],
        ["high"],
        injection,
        "worker-1",
    ]


def test_build_where_rejects_unknown_enum_values():
    with pytest.raises(ValueError):
        build_where(EventFilters(event_types=("made-up",)))
    with pytest.raises(ValueError):
        build_where(EventFilters(severities=("made-up",)))


def test_build_where_rejects_reversed_time_range():
    with pytest.raises(ValueError):
        build_where(EventFilters(since=BASE + timedelta(hours=1), until=BASE))


def test_endpoint_label_hides_password():
    label = endpoint_label("postgresql://dashboard:topsecret@db.example:5432/traffic")
    assert "topsecret" not in label
    assert "db.example:5432/traffic" in label
    assert endpoint_label("") == "not configured"


def test_safe_error_message_redacts_dsn_and_password():
    text = safe_error_message(
        RuntimeError(f"could not connect to {SECRET_DSN} with password supersecret"),
        SECRET_DSN,
    )
    assert "supersecret" not in text
    assert SECRET_DSN not in text
    assert "[redacted]" in text


def test_missing_dsn_is_not_configured():
    with pytest.raises(DatabaseNotConfigured):
        fetch_event_summary("", EventFilters())


def test_unreachable_database_raises_sanitized_error():
    with pytest.raises(DataUnavailable) as caught:
        fetch_event_summary(
            SECRET_DSN,
            EventFilters(),
            connect_timeout_seconds=1,
            statement_timeout_ms=500,
        )
    assert "supersecret" not in str(caught.value)
    assert SECRET_DSN not in str(caught.value)


@pytest.mark.integration
def test_event_summary_filters_bounds_and_sources(db, make_event, insert_event):
    first = make_event(
        sequence=1,
        event_type="accident",
        severity="high",
        detected_at=(BASE + timedelta(minutes=10)).isoformat(),
        processed_by="worker-1",
    )
    second = make_event(
        sequence=1,
        event_type="overspeeding",
        severity="low",
        detected_at=(BASE + timedelta(minutes=20)).isoformat(),
        processed_by="worker-2",
    )
    third = make_event(
        sequence=1,
        event_type="accident",
        severity="critical",
        detected_at=(BASE + timedelta(minutes=30)).isoformat(),
        processed_by="worker-1",
    )
    fourth = make_event(
        sequence=1,
        event_type="wrong_way",
        severity="medium",
        detected_at=(BASE + timedelta(minutes=40)).isoformat(),
        processed_by=None,
    )
    for event in (first, second, third, fourth):
        insert_event(db, event)

    summary = fetch_event_summary(
        os.environ["TEST_DATABASE_URL"],
        EventFilters(
            since=BASE,
            until=BASE + timedelta(hours=1),
        ),
        source_label="replica",
        connect_timeout_seconds=2,
        statement_timeout_ms=2000,
        recent_limit=2,
        bucket_interval_seconds=600,
        bucket_limit=3,
    )

    assert summary.total_events == 4
    assert summary.source_label == "replica"
    assert "supersecret" not in summary.endpoint
    assert {row.label: row.count for row in summary.by_type} == {
        "accident": 2,
        "overspeeding": 1,
        "wrong_way": 1,
    }
    assert {row.label: row.count for row in summary.by_severity} == {
        "high": 1,
        "critical": 1,
        "low": 1,
        "medium": 1,
    }
    assert {row.label: row.count for row in summary.worker_contribution} == {
        "worker-1": 2,
        "worker-2": 1,
        "(unprocessed)": 1,
    }
    assert [event.camera_id for event in summary.recent_events] == [
        fourth.camera_id,
        third.camera_id,
    ]
    assert summary.recent_limit == 2
    assert summary.bucket_truncated is True
    assert len(summary.buckets) == 3
    assert [bucket.start for bucket in summary.buckets] == [
        BASE + timedelta(minutes=20),
        BASE + timedelta(minutes=30),
        BASE + timedelta(minutes=40),
    ]

    accident = fetch_event_summary(
        os.environ["TEST_DATABASE_URL"],
        EventFilters(
            since=BASE,
            until=BASE + timedelta(hours=1),
            event_types=("accident",),
        ),
    )
    assert accident.total_events == 2
    assert {row.label for row in accident.by_type} == {"accident"}

    worker_one = fetch_event_summary(
        os.environ["TEST_DATABASE_URL"],
        EventFilters(
            since=BASE,
            until=BASE + timedelta(hours=1),
            processed_by="worker-1",
        ),
    )
    assert worker_one.total_events == 2

    camera = fetch_event_summary(
        os.environ["TEST_DATABASE_URL"],
        EventFilters(
            since=BASE,
            until=BASE + timedelta(hours=1),
            camera_id=first.camera_id,
        ),
    )
    assert camera.total_events == 1
    assert camera.recent_events[0].event_id == first.event_id


@pytest.mark.integration
def test_recent_limit_is_clamped(db):
    summary = fetch_event_summary(
        os.environ["TEST_DATABASE_URL"],
        EventFilters(),
        recent_limit=10_000,
    )
    assert summary.recent_limit == MAX_RECENT_EVENTS


@pytest.mark.integration
def test_connection_is_read_only(db):
    with pytest.raises(DataUnavailable) as caught:
        with read_only_connection(
            os.environ["TEST_DATABASE_URL"],
            statement_timeout_ms=2000,
        ) as conn:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO events (event_id, camera_id, sequence, "
                        "event_type, severity, detected_at, confidence) "
                        "VALUES ('00000000-0000-0000-0000-000000000000', "
                        "'read-only-test', 1, 'accident', 'low', now(), 0.5)"
                    )
    assert "read-only" in str(caught.value).lower()


@pytest.mark.integration
def test_statement_timeout_is_enforced(db):
    with pytest.raises(DataUnavailable) as caught:
        with read_only_connection(
            os.environ["TEST_DATABASE_URL"],
            statement_timeout_ms=50,
        ) as conn:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute("SELECT pg_sleep(0.5)")
    assert "timeout" in str(caught.value).lower()
