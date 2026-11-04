from __future__ import annotations

import json
from pathlib import Path

from storage.scripts.run_trial import (
    _database_conninfo,
    _lag,
    _paths,
    _read_jsonl,
    sanitize_name,
    wait_for_assignments,
)


def test_sanitize_name_is_identifier_safe_and_bounded():
    assert sanitize_name("Effectively Once / 1", prefix="p3_run_") == "p3_run_effectively_once_1"
    assert sanitize_name("123 run", prefix="p3_run_") == "p3_run_r_123_run"
    assert len(sanitize_name("x" * 100, prefix="p3_run_", max_length=20)) <= 20


def test_database_conninfo_changes_only_database():
    dsn = "postgresql://user:secret@db.example:5432/postgres?sslmode=require"
    changed = _database_conninfo(dsn, "p3_run_test")
    assert "dbname=p3_run_test" in changed or "p3_run_test" in changed
    assert "secret" in changed
    assert "db.example" in changed


def test_lag_detects_complete_and_missing_commits():
    ends = {0: 10, 1: 5}
    assert _lag({0: 10, 1: 5}, ends)["complete"] is True
    partial = _lag({0: 9, 1: 5}, ends)
    assert partial["complete"] is False
    assert partial["per_partition"]["0"] == 1
    unknown = _lag({0: None, 1: 5}, ends)
    assert unknown["complete"] is False
    assert unknown["per_partition"]["0"] is None


def test_paths_and_jsonl_reader(tmp_path):
    paths = _paths(tmp_path, 2)
    assert paths.worker_metrics == [
        tmp_path / "worker-1.jsonl",
        tmp_path / "worker-2.jsonl",
    ]
    path = tmp_path / "worker-1.jsonl"
    path.write_text(
        '{"kind":"partitions_assigned","partitions":[0,1]}\n'
        "\n"
        "{broken\n"
        '{"kind":"sample","window_seconds":1}\n',
        encoding="utf-8",
    )
    records = _read_jsonl(path)
    assert len(records) == 2
    assert records[0]["partitions"] == [0, 1]


def test_wait_for_assignments_reads_latest_assignment(tmp_path):
    first = tmp_path / "worker-1.jsonl"
    second = tmp_path / "worker-2.jsonl"
    first.write_text(
        json.dumps({"kind": "partitions_assigned", "partitions": [0, 1]}) + "\n",
        encoding="utf-8",
    )
    second.write_text(
        json.dumps({"kind": "partitions_assigned", "partitions": [2, 3]}) + "\n",
        encoding="utf-8",
    )
    result = wait_for_assignments(
        [first, second], expected_partitions=4, timeout_seconds=2
    )
    assert result["ready"] is True
    assert result["per_worker"] == {"worker-1": [0, 1], "worker-2": [2, 3]}
