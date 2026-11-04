#!/usr/bin/env python3
"""Collect sanitized trial results under results/storage/.

Raw JSONL, logs and full reconciliation reports stay under ignored
``runs/<run-id>/``.  This collector reads the compact ``result.json`` files and
writes the report tables/manifest that belong in the repository:

    results/storage/run_manifest.json
    results/storage/crash_trials.csv
    results/storage/postgres_restart_rehearsal.json

No DSN or password is written; the trial results already store endpoint labels
rather than connection strings.  Reported numbers trace back to the run
directory recorded in each row.
"""

from __future__ import annotations

import argparse
import csv
import glob
import json
import os
import platform
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

REPO_ROOT = Path(__file__).resolve().parents[2]

RESULT_FIELDS = [
    "run_id",
    "strategy",
    "status",
    "verdict",
    "action_type",
    "drain_complete",
    "drain_waited_seconds",
    "expected_unique_event_ids",
    "stored_expected_event_ids",
    "missing_expected_event_ids",
    "critical_missing",
    "unexpected_stored_rows",
    "input_conflict_missing_event_ids",
    "excluded_probe_rows",
    "processed_attempts_from_samples",
    "duplicate_attempts_from_samples",
    "duplicate_attempt_ratio",
    "producer_produced_total",
    "producer_delivered_total",
    "producer_delivered_per_second",
    "producer_window_seconds",
    "workers",
    "partitions",
    "events_per_second",
    "processing_cost_seconds",
    "metrics_interval_seconds",
    "duration_seconds",
    "topic",
    "database",
    "started_at",
    "finished_at",
    "evidence_run_dir",
]


class CollectionError(RuntimeError):
    pass


def _portable_path(value: Any) -> Any:
    """Keep committed evidence paths relative to the repository root."""

    if value is None:
        return None
    try:
        return Path(str(value)).resolve().relative_to(REPO_ROOT).as_posix()
    except (OSError, ValueError):
        return str(value)


def load_results(patterns: Sequence[str]) -> list[dict[str, Any]]:
    paths: list[str] = []
    for pattern in patterns:
        paths.extend(sorted(glob.glob(pattern)))
    paths = list(dict.fromkeys(paths))
    if not paths:
        raise CollectionError("no result.json files matched the supplied patterns")

    results: list[dict[str, Any]] = []
    for path in paths:
        try:
            raw = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise CollectionError(f"cannot read {path}: {exc}") from exc
        if not isinstance(raw, Mapping):
            raise CollectionError(f"{path} is not a JSON object")
        result = dict(raw)
        result["_result_path"] = path
        results.append(result)
    return results


def _trial_row(result: Mapping[str, Any]) -> dict[str, Any]:
    settings = result.get("settings") or {}
    counts = result.get("analysis_counts") or {}
    metrics = result.get("metrics") or {}
    sources = metrics.get("sources") or []
    workers = [source for source in sources if source.get("is_worker")]
    producers = [source for source in sources if source.get("is_producer")]
    processed = sum(
        float(source.get("totals", {}).get("processed_total", 0.0))
        for source in workers
    )
    duplicates = sum(
        float(
            source.get("totals", {}).get("duplicates_suppressed_total", 0.0)
        )
        for source in workers
    )
    producer = producers[0] if producers else {}
    producer_totals = producer.get("totals", {})
    producer_window = float(producer.get("window_seconds", 0.0) or 0.0)
    delivered = float(producer_totals.get("delivered_total", 0.0) or 0.0)
    produced = float(producer_totals.get("produced_total", 0.0) or 0.0)
    drain = result.get("drain") or {}
    action = result.get("action") or {}
    timestamps = result.get("timestamps") or {}
    return {
        "run_id": result.get("run_id"),
        "strategy": result.get("strategy"),
        "status": result.get("status"),
        "verdict": result.get("verdict"),
        "action_type": action.get("type"),
        "drain_complete": drain.get("complete"),
        "drain_waited_seconds": drain.get("waited_seconds"),
        "expected_unique_event_ids": counts.get("expected_unique_event_ids"),
        "stored_expected_event_ids": counts.get("stored_expected_event_ids"),
        "missing_expected_event_ids": counts.get("missing_expected_event_ids"),
        "critical_missing": counts.get("critical_missing"),
        "unexpected_stored_rows": counts.get("unexpected_stored_rows"),
        "input_conflict_missing_event_ids": counts.get(
            "input_conflict_missing_event_ids"
        ),
        "excluded_probe_rows": counts.get("excluded_probe_rows"),
        "processed_attempts_from_samples": processed,
        "duplicate_attempts_from_samples": duplicates,
        "duplicate_attempt_ratio": (
            duplicates / processed if processed > 0 else None
        ),
        "producer_produced_total": produced,
        "producer_delivered_total": delivered,
        "producer_delivered_per_second": (
            delivered / producer_window if producer_window > 0 else None
        ),
        "producer_window_seconds": producer_window,
        "workers": settings.get("workers"),
        "partitions": settings.get("partitions"),
        "events_per_second": settings.get("events_per_second"),
        "processing_cost_seconds": settings.get("processing_cost_seconds"),
        "metrics_interval_seconds": settings.get("metrics_interval_seconds"),
        "duration_seconds": settings.get("duration_seconds"),
        "topic": settings.get("topic"),
        "database": settings.get("database"),
        "started_at": timestamps.get("started_at"),
        "finished_at": timestamps.get("finished_at"),
        "evidence_run_dir": _portable_path(
            (result.get("evidence_paths") or {}).get("run_dir")
        ),
    }


def _git_value(*args: str) -> str | None:
    try:
        return subprocess.check_output(
            ["git", "-C", str(REPO_ROOT), *args],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.SubprocessError):
        return None


def repository_environment(
    *, postgres_version: str = "not recorded", topology: str = "not recorded"
) -> dict[str, Any]:
    dirty = _git_value("status", "--porcelain")
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "git_commit": _git_value("rev-parse", "HEAD"),
        "git_dirty": bool(dirty),
        "python_version": platform.python_version(),
        "platform": platform.platform(),
        "postgres_server_version": postgres_version,
        "database_topology": topology,
        "note": (
            "Trial outputs were produced from this working tree; raw runs are "
            "under ignored runs/<run-id>/."
        ),
    }


def collect(
    results: Sequence[Mapping[str, Any]],
    *,
    environment: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    rows = [_trial_row(result) for result in results]
    rows.sort(key=lambda row: (row["strategy"] or "", row["run_id"] or ""))
    manifest = {
        "generated_from": "storage/scripts/collect_results.py",
        "environment": dict(environment or repository_environment()),
        "trial_count": len(rows),
        "trials": rows,
        "raw_results": [
            _portable_path(result["_result_path"]) for result in results
        ],
    }
    return manifest


def write_manifest(manifest: Mapping[str, Any], output_dir: str | Path) -> Path:
    destination = Path(output_dir) / "run_manifest.json"
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )
    return destination


def write_csv(manifest: Mapping[str, Any], output_dir: str | Path) -> Path:
    destination = Path(output_dir) / "crash_trials.csv"
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=RESULT_FIELDS)
        writer.writeheader()
        for row in manifest["trials"]:
            writer.writerow({key: row.get(key) for key in RESULT_FIELDS})
    return destination


def write_restart_rehearsal(
    results: Sequence[Mapping[str, Any]],
    output_dir: str | Path,
) -> Path | None:
    restart_rows = [
        result
        for result in results
        if (result.get("action") or {}).get("type") == "postgres_restart"
    ]
    if not restart_rows:
        return None
    payload = {
        "note": (
            "Local Compose PostgreSQL restart rehearsal. This is not a "
            "replicated RDS failover and does not prove sustained worker "
            "recovery; G3 remains the gate for that claim."
        ),
        "trials": [
            {
                "run_id": result.get("run_id"),
                "strategy": result.get("strategy"),
                "status": result.get("status"),
                "action": result.get("action"),
                "original_worker_exit_codes_at_end": result.get(
                    "original_worker_exit_codes_at_end"
                ),
                "drain": result.get("drain"),
                "analysis_counts": result.get("analysis_counts"),
                "verdict": result.get("verdict"),
            }
            for result in restart_rows
        ],
    }
    destination = Path(output_dir) / "postgres_restart_rehearsal.json"
    destination.write_text(
        json.dumps(payload, indent=2) + "\n", encoding="utf-8"
    )
    return destination


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--result-glob",
        action="append",
        default=[],
        help="result.json glob (repeatable; default runs/*/result.json)",
    )
    parser.add_argument("--output-dir", default="results/storage")
    parser.add_argument(
        "--postgres-version",
        default=os.getenv("POSTGRES_VERSION", "not recorded"),
        help="recorded PostgreSQL server version (e.g. 16.13)",
    )
    parser.add_argument(
        "--database-topology",
        default=os.getenv(
            "DATABASE_TOPOLOGY", "not recorded"
        ),
        help="recorded topology, e.g. 'local Compose single primary'",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)

    patterns = args.result_glob or ["runs/*/result.json"]
    try:
        results = load_results(patterns)
        manifest = collect(
            results,
            environment=repository_environment(
                postgres_version=args.postgres_version,
                topology=args.database_topology,
            ),
        )
    except CollectionError as exc:
        print(f"collect_results: {exc}", file=sys.stderr)
        return 2

    manifest_path = write_manifest(manifest, args.output_dir)
    csv_path = write_csv(manifest, args.output_dir)
    restart_path = write_restart_rehearsal(results, args.output_dir)
    print(f"manifest: {manifest_path}")
    print(f"trial table: {csv_path}")
    if restart_path:
        print(f"restart rehearsal: {restart_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
