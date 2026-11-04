"""Dashboard settings tests, including stale and cache boundaries."""

from __future__ import annotations

import pytest

from dashboard.settings import DashboardSettings


def test_defaults_match_the_plan():
    settings = DashboardSettings.from_env({})
    assert settings.metrics_interval_seconds == 2.0
    assert settings.refresh_seconds == 2.0
    assert settings.stale_after_seconds == 6.0
    assert settings.cache_ttl_seconds <= settings.refresh_seconds
    assert settings.reader_configured is False
    assert settings.writer_configured is False


def test_environment_values_are_trimmed_and_parsed():
    settings = DashboardSettings.from_env(
        {
            "DATABASE_URL": "  postgresql://writer/db  ",
            "READ_DATABASE_URL": " postgresql://reader/db ",
            "METRICS_GLOB": " /tmp/run/worker-*.jsonl ",
            "METRICS_INTERVAL_SECONDS": "0.5",
            "DASHBOARD_REFRESH_SECONDS": "1.5",
            "DASHBOARD_RATE_WINDOW_SECONDS": "30",
            "DASHBOARD_CONNECT_TIMEOUT_SECONDS": "1",
            "DASHBOARD_STATEMENT_TIMEOUT_MS": "500",
            "DASHBOARD_RECENT_EVENTS": "50",
            "DASHBOARD_BUCKET_INTERVAL_SECONDS": "60",
            "DASHBOARD_BUCKET_LIMIT": "24",
        }
    )
    assert settings.database_url == "postgresql://writer/db"
    assert settings.read_database_url == "postgresql://reader/db"
    assert settings.metrics_glob == "/tmp/run/worker-*.jsonl"
    assert settings.stale_after_seconds == 5.0
    assert settings.cache_ttl_seconds == 1.5
    assert settings.recent_event_limit == 50
    assert settings.bucket_interval_seconds == 60
    assert settings.bucket_limit == 24


def test_short_refresh_keeps_cache_ttl_at_or_below_refresh():
    settings = DashboardSettings(refresh_seconds=0.25)
    assert settings.cache_ttl_seconds == 0.25


@pytest.mark.parametrize(
    "name,value",
    [
        ("METRICS_INTERVAL_SECONDS", "not-a-number"),
        ("METRICS_INTERVAL_SECONDS", "0"),
        ("DASHBOARD_REFRESH_SECONDS", "-1"),
        ("DASHBOARD_STATEMENT_TIMEOUT_MS", "1.5"),
        ("DASHBOARD_BUCKET_LIMIT", "0"),
    ],
)
def test_invalid_environment_values_are_rejected(name, value):
    with pytest.raises(ValueError):
        DashboardSettings.from_env({name: value})


def test_dsn_repr_is_hidden():
    settings = DashboardSettings(
        database_url="postgresql://user:supersecret@host/db",
        read_database_url="postgresql://user:othersecret@host/db",
    )
    assert "supersecret" not in repr(settings)
    assert "othersecret" not in repr(settings)
