"""Replica role/backlog tests, including fabricated standby observations."""

from __future__ import annotations

import os
from datetime import datetime, timezone

import pytest

from dashboard.replica import (
    STATUS_AVAILABLE,
    STATUS_LAG_UNAVAILABLE,
    STATUS_NOT_CONFIGURED,
    STATUS_READER_NOT_REPLICA,
    STATUS_READER_UNAVAILABLE,
    STATUS_WRITER_UNAVAILABLE,
    EndpointObservation,
    evaluate_replication,
    observe_endpoint,
    observe_replica,
    parse_lsn,
)

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


def _endpoint(
    *,
    label="writer",
    configured=True,
    reachable=True,
    in_recovery=False,
    current_wal_lsn=None,
    replay_lsn=None,
    timeline=1,
    replay_age_seconds=None,
):
    return EndpointObservation(
        label=label,
        configured=configured,
        reachable=reachable,
        role="standby" if in_recovery else "primary",
        in_recovery=in_recovery,
        endpoint=f"{label}.example:5432/traffic",
        observed_at=NOW,
        current_wal_lsn=current_wal_lsn,
        replay_lsn=replay_lsn,
        timeline=timeline,
        replay_age_seconds=replay_age_seconds,
    )


def test_parse_lsn():
    assert parse_lsn("0/1000") == 4096
    assert parse_lsn("1/0") == 2**32
    assert parse_lsn("not-an-lsn") is None
    assert parse_lsn(None) is None


def test_no_reader_is_not_configured_not_zero_lag():
    writer = _endpoint(current_wal_lsn="0/2000")
    observation = evaluate_replication(writer, None, now=NOW)

    assert observation.status == STATUS_NOT_CONFIGURED
    assert observation.lag_bytes is None
    assert observation.lag_available is False
    assert "not configured" in observation.lag_label
    assert "no zero-lag claim" in observation.detail.lower()


def test_reader_standby_reports_approximate_byte_backlog():
    writer = _endpoint(current_wal_lsn="0/2000")
    reader = _endpoint(
        label="reader",
        in_recovery=True,
        replay_lsn="0/1000",
        replay_age_seconds=2.5,
    )
    observation = evaluate_replication(writer, reader, now=NOW)

    assert observation.status == STATUS_AVAILABLE
    assert observation.lag_available is True
    assert observation.lag_bytes == 4096
    assert observation.replay_age_seconds == 2.5
    assert "not time-to-visibility" in observation.detail


def test_timeline_mismatch_makes_lag_unavailable():
    writer = _endpoint(current_wal_lsn="0/2000", timeline=1)
    reader = _endpoint(
        label="reader",
        in_recovery=True,
        replay_lsn="0/1000",
        timeline=2,
    )
    observation = evaluate_replication(writer, reader, now=NOW)

    assert observation.status == STATUS_LAG_UNAVAILABLE
    assert observation.lag_available is False
    assert observation.lag_bytes is None
    assert "timeline" in (observation.lag_reason or "")


def test_reader_on_primary_is_not_a_replica():
    writer = _endpoint(current_wal_lsn="0/2000")
    reader = _endpoint(
        label="reader",
        in_recovery=False,
        current_wal_lsn="0/2000",
    )
    observation = evaluate_replication(writer, reader, now=NOW)

    assert observation.status == STATUS_READER_NOT_REPLICA
    assert observation.lag_available is False
    assert observation.lag_bytes is None


def test_unavailable_reader_does_not_use_writer_fallback():
    writer = _endpoint(current_wal_lsn="0/2000")
    reader = _endpoint(label="reader", reachable=False, in_recovery=None)
    observation = evaluate_replication(writer, reader, now=NOW)

    assert observation.status == STATUS_READER_UNAVAILABLE
    assert observation.lag_available is False
    assert observation.lag_bytes is None
    assert "No writer fallback" in observation.detail


def test_unavailable_writer_keeps_reader_role_visible():
    writer = _endpoint(reachable=False, in_recovery=None)
    reader = _endpoint(label="reader", in_recovery=True, replay_lsn="0/1000")
    observation = evaluate_replication(writer, reader, now=NOW)

    assert observation.status == STATUS_WRITER_UNAVAILABLE
    assert observation.lag_available is False
    assert observation.reader is reader


@pytest.mark.integration
def test_observe_primary_endpoint(db):
    dsn = os.environ["TEST_DATABASE_URL"]
    observation = observe_endpoint(
        dsn,
        "writer",
        connect_timeout_seconds=2,
        statement_timeout_ms=2000,
    )
    assert observation.configured is True
    assert observation.reachable is True
    assert observation.in_recovery is False
    assert observation.role == "primary"
    assert observation.current_wal_lsn is not None
    assert observation.timeline is not None


@pytest.mark.integration
def test_observe_replica_without_reader_is_not_configured(db):
    observation = observe_replica(
        os.environ["TEST_DATABASE_URL"],
        "",
        connect_timeout_seconds=2,
        statement_timeout_ms=2000,
    )
    assert observation.status == STATUS_NOT_CONFIGURED
    assert observation.lag_bytes is None
    assert observation.reader is None


@pytest.mark.integration
def test_observe_replica_reader_on_primary_is_labelled(db):
    dsn = os.environ["TEST_DATABASE_URL"]
    observation = observe_replica(
        dsn,
        dsn,
        connect_timeout_seconds=2,
        statement_timeout_ms=2000,
    )
    assert observation.status == STATUS_READER_NOT_REPLICA
    assert observation.reader is not None
    assert observation.reader.in_recovery is False
    assert observation.lag_bytes is None


@pytest.mark.integration
def test_observe_replica_unavailable_reader_is_reported(db):
    secret = "postgresql://postgres:supersecret@127.0.0.1:1/nope"
    observation = observe_replica(
        os.environ["TEST_DATABASE_URL"],
        secret,
        connect_timeout_seconds=1,
        statement_timeout_ms=500,
    )
    assert observation.status == STATUS_READER_UNAVAILABLE
    assert observation.reader is not None
    assert observation.reader.reachable is False
    assert "supersecret" not in str(observation)
    assert observation.lag_bytes is None
