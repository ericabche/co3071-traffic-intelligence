"""Streamlit AppTest coverage for the failure states the UI must survive."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest

APP_PATH = Path(__file__).resolve().parents[1] / "app.py"


def _clear_dashboard_env(monkeypatch):
    for name in (
        "DATABASE_URL",
        "READ_DATABASE_URL",
        "METRICS_GLOB",
        "METRICS_INTERVAL_SECONDS",
        "DASHBOARD_REFRESH_SECONDS",
        "DASHBOARD_RATE_WINDOW_SECONDS",
        "DASHBOARD_CONNECT_TIMEOUT_SECONDS",
        "DASHBOARD_STATEMENT_TIMEOUT_MS",
        "DASHBOARD_RECENT_EVENTS",
        "DASHBOARD_BUCKET_INTERVAL_SECONDS",
        "DASHBOARD_BUCKET_LIMIT",
    ):
        monkeypatch.delenv(name, raising=False)


def _run_app() -> AppTest:
    import streamlit as st

    st.cache_data.clear()
    return AppTest.from_file(str(APP_PATH), default_timeout=20).run()


def _all_text(app: AppTest) -> str:
    parts = [repr(app)]
    for collection in (
        app.title,
        app.subheader,
        app.caption,
        app.markdown,
        app.text,
        app.info,
        app.warning,
        app.error,
        app.metric,
    ):
        for element in collection:
            parts.append(str(getattr(element, "value", "")))
            parts.append(str(getattr(element, "label", "")))
    return "\n".join(parts)


def test_app_without_sources_is_usable_and_does_not_claim_zero_lag(monkeypatch):
    _clear_dashboard_env(monkeypatch)
    app = _run_app()

    assert len(app.exception) == 0
    text = _all_text(app)
    assert "NOT CONFIGURED / NOT APPLICABLE" in text
    assert "no zero-lag claim" in text
    assert "Worker state is unknown" in text
    assert "DATABASE_URL is not set" in text


def test_app_survives_writer_down_while_metrics_panel_works(monkeypatch, tmp_path):
    _clear_dashboard_env(monkeypatch)
    metrics_path = tmp_path / "worker-1.jsonl"
    now = datetime.now(timezone.utc)
    metrics_path.write_text(
        json.dumps(
            {
                "ts": now.isoformat(),
                "source": "worker-1",
                "kind": "sample",
                "window_seconds": 2,
                "processed_total": 10,
                "commit_strategy": "effectively_once",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setenv(
        "DATABASE_URL",
        "postgresql://postgres:supersecret@127.0.0.1:1/nope",
    )
    monkeypatch.setenv("METRICS_GLOB", str(metrics_path))
    monkeypatch.setenv("DASHBOARD_CONNECT_TIMEOUT_SECONDS", "1")
    monkeypatch.setenv("DASHBOARD_STATEMENT_TIMEOUT_MS", "500")

    app = _run_app()

    assert len(app.exception) == 0
    assert app.dataframe, "worker metrics should still render"
    worker_frame = app.dataframe[0].value
    assert "worker-1" in worker_frame["Worker"].tolist()
    text = _all_text(app)
    assert "connection failed" in text
    assert "supersecret" not in text
    assert "NOT CONFIGURED / NOT APPLICABLE" in text


def test_app_reports_unavailable_replica_without_silent_writer_fallback(
    monkeypatch, tmp_path
):
    _clear_dashboard_env(monkeypatch)
    metrics_path = tmp_path / "worker-1.jsonl"
    metrics_path.write_text(
        json.dumps(
            {
                "ts": datetime.now(timezone.utc).isoformat(),
                "source": "worker-1",
                "kind": "worker_started",
                "commit_strategy": "at_least_once",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("METRICS_GLOB", str(metrics_path))
    monkeypatch.setenv(
        "READ_DATABASE_URL",
        "postgresql://reader:readersecret@127.0.0.1:1/nope",
    )
    monkeypatch.setenv("DASHBOARD_CONNECT_TIMEOUT_SECONDS", "1")
    monkeypatch.setenv("DASHBOARD_STATEMENT_TIMEOUT_MS", "500")

    app = _run_app()

    assert len(app.exception) == 0
    text = _all_text(app)
    assert "replica events unavailable" in text
    assert "A failed replica is not replaced by writer reads automatically" in text
    assert "readersecret" not in text


@pytest.mark.integration
def test_app_renders_event_panel_from_configured_writer(
    monkeypatch, db, make_event, insert_event
):
    _clear_dashboard_env(monkeypatch)
    event = make_event(
        detected_at=datetime.now(timezone.utc).isoformat(),
        processed_at=datetime.now(timezone.utc).isoformat(),
        processed_by="worker-app-test",
    )
    insert_event(db, event)
    monkeypatch.setenv("DATABASE_URL", os.environ["TEST_DATABASE_URL"])

    app = _run_app()

    assert len(app.exception) == 0
    metrics = {metric.label: metric.value for metric in app.metric}
    assert "Stored events (matching filters)" in metrics
    assert int(metrics["Stored events (matching filters)"].replace(",", "")) >= 1
    text = _all_text(app)
    assert "writer (no read endpoint configured)" in text
    assert "NOT CONFIGURED / NOT APPLICABLE" in text


def test_app_marks_stale_worker_and_keeps_rendering(monkeypatch, tmp_path):
    _clear_dashboard_env(monkeypatch)
    metrics_path = tmp_path / "worker-stale.jsonl"
    old = datetime.now(timezone.utc) - timedelta(seconds=60)
    metrics_path.write_text(
        json.dumps(
            {
                "ts": old.isoformat(),
                "source": "worker-stale",
                "kind": "sample",
                "window_seconds": 2,
                "processed_total": 10,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("METRICS_GLOB", str(metrics_path))

    app = _run_app()

    assert len(app.exception) == 0
    frame = app.dataframe[0].value
    assert frame["Worker"].tolist() == ["worker-stale"]
    assert frame["State"].tolist() == ["stale"]
    assert "does not prove" in _all_text(app)


def test_app_rerun_does_not_double_count_metrics(monkeypatch, tmp_path):
    _clear_dashboard_env(monkeypatch)
    metrics_path = tmp_path / "worker-rerun.jsonl"
    now = datetime.now(timezone.utc)
    metrics_path.write_text(
        json.dumps(
            {
                "ts": now.isoformat(),
                "source": "worker-rerun",
                "kind": "sample",
                "window_seconds": 2,
                "processed_total": 10,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("METRICS_GLOB", str(metrics_path))

    app = _run_app()
    first = app.dataframe[0].value
    app.run()
    second = app.dataframe[0].value

    assert len(app.exception) == 0
    assert first["Processed attempts/s"].tolist() == ["5.00/s"]
    assert second["Processed attempts/s"].tolist() == ["5.00/s"]
    assert second["Samples"].tolist() == [1]
