from __future__ import annotations

import json

from storage.scripts.metrics_summary import (
    expand_metrics_paths,
    summarize_metrics,
    worker_duplicate_attempts,
)


def write_jsonl(path, records):
    path.write_text(
        "\n".join(json.dumps(record) for record in records) + "\n",
        encoding="utf-8",
    )


def test_summarize_metrics_sums_window_totals_and_lifecycle(tmp_path):
    worker = tmp_path / "worker-1.jsonl"
    write_jsonl(
        worker,
        [
            {
                "ts": "2026-01-01T00:00:00+00:00",
                "source": "worker-1",
                "kind": "worker_started",
                "commit_strategy": "effectively_once",
            },
            {
                "ts": "2026-01-01T00:00:01+00:00",
                "source": "worker-1",
                "kind": "partitions_assigned",
                "partitions": [0, 1],
            },
            {
                "ts": "2026-01-01T00:00:02+00:00",
                "source": "worker-1",
                "kind": "sample",
                "window_seconds": 1.0,
                "processed_total": 10,
                "duplicates_suppressed_total": 2,
                "critical_total": 1,
            },
            {
                "ts": "2026-01-01T00:00:03+00:00",
                "source": "worker-1",
                "kind": "sample",
                "window_seconds": 2.0,
                "processed_total": 20,
                "duplicates_suppressed_total": 3,
                "critical_total": 4,
            },
            {
                "ts": "2026-01-01T00:00:04+00:00",
                "source": "worker-1",
                "kind": "partitions_revoked",
                "partitions": [1],
            },
            {
                "ts": "2026-01-01T00:00:05+00:00",
                "source": "worker-1",
                "kind": "worker_stopped",
                "written": 27,
                "duplicates": 5,
            },
        ],
    )
    summary = summarize_metrics([str(worker)])
    source = summary.sources[0]

    assert source["strategy"] == "effectively_once"
    assert source["clean_shutdown"] is True
    assert source["worker_stopped"] == {"written": 27, "duplicates": 5}
    assert source["totals"]["processed_total"] == 30
    assert source["totals"]["duplicates_suppressed_total"] == 5
    assert source["window_seconds"] == 3.0
    assert source["rates"]["processed_per_second"] == 10.0
    assert source["duplicate_attempt_ratio"] == 5 / 30
    assert source["current_partitions"] == [0]
    assert worker_duplicate_attempts(summary)["duplicate_attempts_from_samples"] == 5


def test_summarize_metrics_survives_partial_lines_and_missing_files(tmp_path):
    worker = tmp_path / "worker-2.jsonl"
    worker.write_text(
        '{"ts":"2026-01-01T00:00:00+00:00","source":"worker-2","kind":"worker_started"}\n'
        "\n"
        "{not json}\n"
        '{"ts":"2026-01-01T00:00:02+00:00","source":"worker-2","kind":"sample",'
        '"window_seconds":2.0,"processed_total":4}\n',
        encoding="utf-8",
    )
    summary = summarize_metrics([str(worker), str(tmp_path / "absent-*.jsonl")])
    assert len(summary.files) == 1
    assert summary.files[0].warnings == 1
    assert summary.files[0].records == 2
    assert summary.sources[0]["totals"]["processed_total"] == 4
    assert any("invalid JSON" in warning for warning in summary.warnings)


def test_expand_metrics_paths_does_not_scan_unrelated_files(tmp_path):
    wanted = tmp_path / "worker-1.jsonl"
    wanted.write_text("{}\n", encoding="utf-8")
    other = tmp_path / "unrelated.jsonl"
    other.write_text("{}\n", encoding="utf-8")

    assert expand_metrics_paths([str(wanted)]) == [str(wanted.resolve())]
    assert expand_metrics_paths([str(tmp_path / "missing-*.jsonl")]) == []


def test_no_matching_files_is_an_explicit_warning():
    summary = summarize_metrics(["does-not-exist-*.jsonl"])
    assert summary.files == ()
    assert any("no metrics files matched" in warning for warning in summary.warnings)
