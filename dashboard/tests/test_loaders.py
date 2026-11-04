"""Loader tests: one failed source must not take down the others."""

from __future__ import annotations

import json
from datetime import datetime, timezone

from dashboard.data import EventFilters
from dashboard.loaders import load_events, load_metrics, load_replica
from dashboard.replica import STATUS_NOT_CONFIGURED

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
SECRET_DSN = "postgresql://postgres:supersecret@127.0.0.1:1/nope"


def test_metrics_loader_returns_warnings_not_an_exception(tmp_path):
    path = tmp_path / "worker.jsonl"
    path.write_text("{bad json\n", encoding="utf-8")

    result = load_metrics(
        str(path),
        interval_seconds=2,
        stale_after_seconds=6,
        rate_window_seconds=60,
        now=NOW,
    )
    assert result.ok is True
    assert result.value is not None
    assert result.value.warning_count == 1


def test_events_loader_catches_database_failure_without_leaking_secret():
    result = load_events(
        SECRET_DSN,
        EventFilters(),
        source_label="writer",
        connect_timeout_seconds=1,
        statement_timeout_ms=500,
        recent_limit=100,
        bucket_interval_seconds=300,
        bucket_limit=288,
    )
    assert result.ok is False
    assert result.error is not None
    assert "supersecret" not in result.error
    assert SECRET_DSN not in result.error


def test_sources_fail_independently(tmp_path):
    metrics_path = tmp_path / "worker.jsonl"
    metrics_path.write_text(
        json.dumps(
            {
                "ts": NOW.isoformat(),
                "source": "worker-1",
                "kind": "sample",
                "window_seconds": 2,
                "processed_total": 4,
            }
        )
        + "\n",
        encoding="utf-8",
    )

    metrics = load_metrics(
        str(metrics_path),
        interval_seconds=2,
        stale_after_seconds=6,
        rate_window_seconds=60,
        now=NOW,
    )
    events = load_events(
        SECRET_DSN,
        EventFilters(),
        source_label="replica",
        connect_timeout_seconds=1,
        statement_timeout_ms=500,
        recent_limit=100,
        bucket_interval_seconds=300,
        bucket_limit=288,
    )
    replica = load_replica(
        "",
        "",
        connect_timeout_seconds=1,
        statement_timeout_ms=500,
        now=NOW,
    )

    assert metrics.ok is True
    assert metrics.value.workers[0].processed_per_second == 2.0
    assert events.ok is False
    assert replica.ok is True
    assert replica.value.status == STATUS_NOT_CONFIGURED
