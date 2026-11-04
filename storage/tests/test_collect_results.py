from __future__ import annotations

import csv
import json

from storage.scripts.collect_results import (
    collect,
    load_results,
    write_csv,
    write_manifest,
    write_restart_rehearsal,
)


def result(run_id, strategy="effectively_once", action_type=None):
    return {
        "run_id": run_id,
        "strategy": strategy,
        "status": "completed",
        "verdict": "complete",
        "settings": {
            "workers": 2,
            "partitions": 4,
            "events_per_second": 60,
            "processing_cost_seconds": 0.02,
            "metrics_interval_seconds": 0.5,
            "duration_seconds": 12,
            "topic": f"p3-run-{run_id}",
            "database": "localhost:5432/p3_run_x",
        },
        "timestamps": {
            "started_at": "2026-01-01T00:00:00+00:00",
            "finished_at": "2026-01-01T00:00:20+00:00",
        },
        "timestamps_note": "no DSN here",
        "drain": {"complete": True, "waited_seconds": 1.5},
        "action": {"type": action_type} if action_type else {},
        "analysis_counts": {
            "expected_unique_event_ids": 100,
            "stored_expected_event_ids": 100,
            "missing_expected_event_ids": 0,
            "critical_missing": 0,
            "unexpected_stored_rows": 0,
            "input_conflict_missing_event_ids": 0,
            "excluded_probe_rows": 0,
        },
        "metrics": {
            "sources": [
                {
                    "is_worker": True,
                    "totals": {
                        "processed_total": 100,
                        "duplicates_suppressed_total": 2,
                    },
                }
            ]
        },
        "evidence_paths": {"run_dir": f"runs/{run_id}"},
    }


def test_collect_results_writes_sanitized_manifest_and_csv(tmp_path):
    first = tmp_path / "run-1.json"
    second = tmp_path / "run-2.json"
    first.write_text(json.dumps(result("run-1")), encoding="utf-8")
    second.write_text(
        json.dumps(result("run-2", "at_most_once", "postgres_restart")),
        encoding="utf-8",
    )

    results = load_results([str(tmp_path / "*.json")])
    manifest = collect(results)
    manifest_path = write_manifest(manifest, tmp_path / "results")
    csv_path = write_csv(manifest, tmp_path / "results")
    restart_path = write_restart_rehearsal(results, tmp_path / "results")

    assert manifest["trial_count"] == 2
    rows = list(csv.DictReader(csv_path.open(encoding="utf-8")))
    assert {row["run_id"] for row in rows} == {"run-1", "run-2"}
    assert "password" not in manifest_path.read_text(encoding="utf-8").lower()
    assert restart_path is not None
    restart = json.loads(restart_path.read_text(encoding="utf-8"))
    assert len(restart["trials"]) == 1
    assert restart["trials"][0]["run_id"] == "run-2"
