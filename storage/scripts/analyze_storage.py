#!/usr/bin/env python3
"""Reconcile a run topic's expected event IDs with PostgreSQL rows.

The expected manifest comes from ``capture_expected.py``.  This tool reports:

- expected IDs present and missing from the events table;
- unexpected stored IDs (another run database, or probe rows not excluded);
- critical-event loss, using the worker's high+critical definition;
- per-camera expected/stored sequence gaps;
- optional duplicate-attempt counters from the worker JSONL files.

A gap query alone misses leading/trailing loss, and
``count(*) == count(DISTINCT event_id)`` proves uniqueness rather than
completeness.  The expected-ID comparison is the completeness check.

Usage:
    PYTHONPATH=app:. python -m storage.scripts.analyze_storage \
        --expected runs/<run-id>/expected.json \
        --database-url postgresql://postgres:traffic@localhost:5432/p3_run_<run-id> \
        --output runs/<run-id>/analysis.json

Exit status is 0 for a completed analysis.  Add ``--fail-on-loss`` (or
``--fail-on-any``) when a scripted trial should fail on unexpected loss.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from storage.scripts.manifest import ExpectedEvent, ExpectedManifest, load_manifest, utc_now
from storage.scripts.metrics_summary import (
    MetricsSummary,
    summarize_metrics,
    worker_duplicate_attempts,
)
from storage.scripts.util import dsn_label, json_safe, safe_error

DEFAULT_PROBE_PREFIXES = ("probe-",)
SEQUENCE_SAMPLE_LIMIT = 100


class AnalysisError(RuntimeError):
    """The reconciliation could not run against the supplied database."""


@dataclass(frozen=True)
class StoredEvent:
    event_id: str
    camera_id: str
    sequence: int
    event_type: str
    severity: str
    detected_at: datetime
    processed_at: datetime | None
    processed_by: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "camera_id": self.camera_id,
            "sequence": self.sequence,
            "event_type": self.event_type,
            "severity": self.severity,
            "detected_at": self.detected_at.isoformat(),
            "processed_at": (
                self.processed_at.isoformat() if self.processed_at else None
            ),
            "processed_by": self.processed_by,
        }


def _load_psycopg():
    try:
        import psycopg
    except ImportError as exc:  # pragma: no cover - environment dependent
        raise AnalysisError(
            "analyze_storage requires psycopg; install app/requirements.txt"
        ) from exc
    return psycopg


def _limited(items: Sequence[Any], limit: int) -> tuple[list[Any], bool]:
    if limit <= 0 or len(items) <= limit:
        return list(items), False
    return list(items[:limit]), True


def _connect(dsn: str):
    if not dsn or not dsn.strip():
        raise AnalysisError("DATABASE_URL or --database-url is required")
    psycopg = _load_psycopg()
    try:
        conn = psycopg.connect(dsn.strip(), autocommit=True)
    except Exception as exc:
        raise AnalysisError(
            f"cannot connect to {dsn_label(dsn)}: {safe_error(exc, dsn)}"
        ) from None
    with conn.cursor() as cur:
        cur.execute("SET application_name = 'traffic-storage-reconcile'")
        cur.execute("SET statement_timeout = '30000ms'")
    return conn


def _create_expected_temp_table(conn, manifest: ExpectedManifest) -> None:
    unique: dict[str, ExpectedEvent] = {}
    for event in manifest.events:
        unique.setdefault(event.event_id, event)

    with conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS pg_temp.storage_expected_events")
        cur.execute(
            """
            CREATE TEMP TABLE storage_expected_events (
                event_id uuid PRIMARY KEY,
                camera_id text NOT NULL,
                sequence bigint NOT NULL,
                event_type text NOT NULL,
                severity text NOT NULL,
                detected_at timestamptz NOT NULL
            ) ON COMMIT PRESERVE ROWS
            """
        )

        rows = [
            (
                event.event_id,
                event.camera_id,
                event.sequence,
                event.event_type,
                event.severity,
                event.detected_at,
            )
            for event in unique.values()
        ]
        for start in range(0, len(rows), 500):
            cur.executemany(
                """
                INSERT INTO pg_temp.storage_expected_events (
                    event_id, camera_id, sequence, event_type, severity, detected_at
                ) VALUES (
                    %s::uuid, %s, %s, %s, %s, %s::timestamptz
                )
                ON CONFLICT (event_id) DO NOTHING
                """,
                rows[start : start + 500],
            )


def _row_to_stored(row: Sequence[Any]) -> StoredEvent:
    return StoredEvent(
        event_id=str(row[0]),
        camera_id=str(row[1]),
        sequence=int(row[2]),
        event_type=str(row[3]),
        severity=str(row[4]),
        detected_at=row[5],
        processed_at=row[6],
        processed_by=row[7],
    )


def fetch_reconciliation_rows(
    conn,
    manifest: ExpectedManifest,
    *,
    exclude_camera_prefixes: Sequence[str] = DEFAULT_PROBE_PREFIXES,
) -> dict[str, Any]:
    """Read only the rows this reconciliation needs.

    Rows whose camera starts with an excluded prefix (probe rows by default)
    are counted and omitted from application-loss comparisons.  The temp table
    is session-local; the events table is never modified.
    """

    prefixes = tuple(
        prefix.strip() for prefix in exclude_camera_prefixes if prefix.strip()
    )
    _create_expected_temp_table(conn, manifest)

    missing_sql = """
        SELECT e.event_id::text, e.camera_id, e.sequence,
               e.event_type, e.severity, e.detected_at
        FROM pg_temp.storage_expected_events AS e
        LEFT JOIN events AS s ON s.event_id = e.event_id
        WHERE s.event_id IS NULL
        ORDER BY e.camera_id, e.sequence, e.event_id
    """
    stored_sql = """
        SELECT s.event_id::text, s.camera_id, s.sequence,
               s.event_type, s.severity, s.detected_at,
               s.processed_at, s.processed_by
        FROM events AS s
        JOIN pg_temp.storage_expected_events AS e ON e.event_id = s.event_id
        ORDER BY s.camera_id, s.sequence, s.event_id
    """

    exclusion_sql = ""
    exclusion_params: list[Any] = []
    if prefixes:
        exclusion_sql = " AND NOT (" + " OR ".join(
            "starts_with(s.camera_id, %s)" for _ in prefixes
        ) + ")"
        exclusion_params = list(prefixes)

    unexpected_sql = f"""
        SELECT s.event_id::text, s.camera_id, s.sequence,
               s.event_type, s.severity, s.detected_at,
               s.processed_at, s.processed_by
        FROM events AS s
        LEFT JOIN pg_temp.storage_expected_events AS e ON e.event_id = s.event_id
        WHERE e.event_id IS NULL
        {exclusion_sql}
        ORDER BY s.camera_id, s.sequence, s.event_id
    """

    with conn.cursor() as cur:
        cur.execute(missing_sql)
        missing_rows = cur.fetchall()

        cur.execute(stored_sql)
        stored_rows = [_row_to_stored(row) for row in cur.fetchall()]

        cur.execute(unexpected_sql, exclusion_params)
        unexpected_rows = [_row_to_stored(row) for row in cur.fetchall()]

        excluded_probe_rows = 0
        if prefixes:
            cur.execute(
                "SELECT count(*) FROM events WHERE "
                + " OR ".join("starts_with(camera_id, %s)" for _ in prefixes),
                list(prefixes),
            )
            row = cur.fetchone()
            excluded_probe_rows = int(row[0]) if row else 0

    return {
        "missing_rows": missing_rows,
        "stored_rows": stored_rows,
        "unexpected_rows": unexpected_rows,
        "excluded_probe_rows": excluded_probe_rows,
    }


def camera_sequence_report(
    expected_events: Sequence[ExpectedEvent],
    stored_events: Sequence[StoredEvent],
) -> list[dict[str, Any]]:
    """Compare per-camera sequence numbers without assuming a fixed range.

    Leading/trailing loss is visible as a missing expected sequence even when
    the remaining stored numbers are internally contiguous.  ``stored_gaps``
    reports holes between the minimum and maximum stored sequence; it is not
    the completeness check by itself.
    """

    expected_by_camera: dict[str, set[int]] = {}
    for event in expected_events:
        expected_by_camera.setdefault(event.camera_id, set()).add(event.sequence)

    stored_by_camera: dict[str, set[int]] = {}
    for event in stored_events:
        stored_by_camera.setdefault(event.camera_id, set()).add(event.sequence)

    report: list[dict[str, Any]] = []
    for camera_id in sorted(set(expected_by_camera) | set(stored_by_camera)):
        expected = expected_by_camera.get(camera_id, set())
        stored = stored_by_camera.get(camera_id, set())

        missing_expected = sorted(expected - stored)
        unexpected = sorted(stored - expected)
        stored_gaps: set[int] = set()
        if stored:
            stored_gaps = set(range(min(stored), max(stored) + 1)) - stored
        expected_gaps: set[int] = set()
        if expected:
            expected_gaps = set(range(min(expected), max(expected) + 1)) - expected

        report.append(
            {
                "camera_id": camera_id,
                "expected_count": len(expected),
                "stored_count": len(stored),
                "expected_range": (
                    [min(expected), max(expected)] if expected else None
                ),
                "stored_range": [min(stored), max(stored)] if stored else None,
                "missing_expected_sequences": missing_expected[:SEQUENCE_SAMPLE_LIMIT],
                "missing_expected_sequence_count": len(missing_expected),
                "unexpected_sequences": unexpected[:SEQUENCE_SAMPLE_LIMIT],
                "unexpected_sequence_count": len(unexpected),
                "stored_gaps": sorted(stored_gaps)[:SEQUENCE_SAMPLE_LIMIT],
                "stored_gap_count": len(stored_gaps),
                "expected_gaps": sorted(expected_gaps)[:SEQUENCE_SAMPLE_LIMIT],
                "expected_gap_count": len(expected_gaps),
            }
        )
    return report


def build_report(
    manifest: ExpectedManifest,
    rows: Mapping[str, Any],
    *,
    database_label: str,
    expected_path: str,
    metrics: MetricsSummary | None = None,
    max_list: int = 5000,
) -> dict[str, Any]:
    expected_ids = manifest.expected_ids()
    stored_ids = {event.event_id for event in rows["stored_rows"]}
    missing_all = expected_ids - stored_ids
    unexpected_ids = expected_ids & {
        event.event_id for event in rows["unexpected_rows"]
    }  # always empty; kept explicit for a sanity check
    unexpected_stored = [
        event
        for event in rows["unexpected_rows"]
        if event.event_id not in expected_ids
    ]

    conflict_ids = manifest.conflict_event_ids()
    input_conflict_missing = missing_all & conflict_ids
    storage_missing = missing_all - conflict_ids

    expected_by_id = {event.event_id: event for event in manifest.events}
    # Keep the first record if Kafka contained a duplicate event_id.
    missing_details = [
        expected_by_id[event_id].to_dict()
        for event_id in sorted(
            storage_missing,
            key=lambda eid: (
                expected_by_id[eid].camera_id,
                expected_by_id[eid].sequence,
                eid,
            ),
        )
    ]
    conflict_missing_details = [
        expected_by_id[event_id].to_dict()
        for event_id in sorted(input_conflict_missing)
    ]
    critical_missing = [
        detail
        for detail in missing_details
        if detail["severity"] in ("high", "critical")
    ]
    critical_conflict_missing = [
        detail
        for detail in conflict_missing_details
        if detail["severity"] in ("high", "critical")
    ]

    limited_missing, missing_truncated = _limited(missing_details, max_list)
    limited_unexpected, unexpected_truncated = _limited(
        [event.to_dict() for event in unexpected_stored], max_list
    )
    limited_critical, critical_truncated = _limited(critical_missing, max_list)

    sequence_report = camera_sequence_report(
        manifest.events, [*rows["stored_rows"], *rows["unexpected_rows"]]
    )
    sequence_issue_cameras = [
        item
        for item in sequence_report
        if item["missing_expected_sequence_count"]
        or item["unexpected_sequence_count"]
        or item["stored_gap_count"]
        or item["expected_gap_count"]
    ]

    if storage_missing:
        verdict = "missing_expected_ids"
    elif unexpected_stored:
        verdict = "complete_with_unexpected_rows"
    else:
        verdict = "complete"

    report: dict[str, Any] = {
        "analyzed_at": utc_now(),
        "expected_manifest": expected_path,
        "run_id": manifest.run_id,
        "topic": manifest.topic,
        "database": database_label,
        "verdict": verdict,
        "counts": {
            "expected_records": len(manifest.events),
            "expected_unique_event_ids": len(expected_ids),
            "stored_expected_event_ids": len(stored_ids),
            "missing_expected_event_ids": len(storage_missing),
            "input_conflict_missing_event_ids": len(input_conflict_missing),
            "unexpected_stored_rows": len(unexpected_stored),
            "excluded_probe_rows": int(rows["excluded_probe_rows"]),
            "critical_expected": sum(
                1 for event in manifest.events if event.is_critical
            ),
            "critical_missing": len(critical_missing),
            "critical_input_conflict_missing": len(critical_conflict_missing),
            "malformed_kafka_records": len(manifest.malformed),
            "duplicate_event_id_records": manifest.duplicate_event_id_records,
            "input_collisions": len(manifest.input_collisions),
        },
        "missing_event_ids": limited_missing,
        "missing_event_ids_truncated": missing_truncated,
        "unexpected_event_ids": limited_unexpected,
        "unexpected_event_ids_truncated": unexpected_truncated,
        "critical_missing": limited_critical,
        "critical_missing_truncated": critical_truncated,
        "input_conflict_missing": conflict_missing_details[:max_list]
        if max_list > 0
        else conflict_missing_details,
        "input_collisions": [dict(item) for item in manifest.input_collisions],
        "malformed_records": [item.to_dict() for item in manifest.malformed],
        "camera_sequence": sequence_report,
        "camera_sequence_issue_cameras": sequence_issue_cameras,
        "expected_manifest_summary": manifest.summary(),
        "notes": [
            "Missing IDs are Kafka-confirmed events absent from the events "
            "table; this is stronger than a row-count or distinct-ID check.",
            "Camera/sequence input collisions are categorized separately: the "
            "database can store only one row for that key.",
            "Malformed Kafka records are poison pills the worker skips; they "
            "are not expected stored rows.",
            "Unexpected rows usually mean the database is not isolated to this "
            "run, or probe rows were not excluded.",
            "Suppressed duplicate attempts are not duplicate rows; the unique "
            "constraints make duplicate rows impossible.",
        ],
    }
    if metrics is not None:
        report["metrics"] = metrics.to_dict()
        report["duplicate_attempts"] = worker_duplicate_attempts(metrics)
    else:
        report["duplicate_attempts"] = None
    # A sanity assertion: every unexpected row is by definition outside the
    # expected ID set.  Keep the variable meaningful if the query changes.
    report["sanity"] = {"unexpected_ids_that_were_expected": len(unexpected_ids)}
    return report


def analyze(
    expected_path: str,
    database_url: str,
    *,
    exclude_camera_prefixes: Sequence[str] = DEFAULT_PROBE_PREFIXES,
    metrics_patterns: Sequence[str] = (),
    max_list: int = 5000,
) -> dict[str, Any]:
    manifest = load_manifest(expected_path)
    conn = _connect(database_url)
    try:
        rows = fetch_reconciliation_rows(
            conn,
            manifest,
            exclude_camera_prefixes=exclude_camera_prefixes,
        )
    except Exception as exc:
        raise AnalysisError(
            f"reconciliation query failed against {dsn_label(database_url)}: "
            f"{safe_error(exc, database_url)}"
        ) from None
    finally:
        try:
            conn.close()
        except Exception:
            pass

    metrics = (
        summarize_metrics(list(metrics_patterns)) if metrics_patterns else None
    )
    return build_report(
        manifest,
        rows,
        database_label=dsn_label(database_url),
        expected_path=expected_path,
        metrics=metrics,
        max_list=max_list,
    )


def _write_json(report: Mapping[str, Any], path: str) -> Path:
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(
        json.dumps(json_safe(dict(report)), indent=2) + "\n", encoding="utf-8"
    )
    return destination


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected", required=True, help="expected manifest JSON")
    parser.add_argument(
        "--database-url",
        default=os.getenv("DATABASE_URL", ""),
        help="run database DSN (default: DATABASE_URL)",
    )
    parser.add_argument("--output", default="", help="report JSON path")
    parser.add_argument(
        "--exclude-camera-prefix",
        action="append",
        default=[],
        help="camera prefix to exclude from unexpected rows (repeatable; "
        "default: probe-)",
    )
    parser.add_argument(
        "--no-probe-exclusion",
        action="store_true",
        help="do not exclude the default probe- camera namespace",
    )
    parser.add_argument(
        "--metrics-glob",
        action="append",
        default=[],
        help="worker/producer JSONL path or glob (repeatable)",
    )
    parser.add_argument(
        "--max-list",
        type=int,
        default=5000,
        help="maximum IDs listed per category; 0 means unlimited (default: 5000)",
    )
    parser.add_argument(
        "--fail-on-loss",
        action="store_true",
        help="exit 2 when Kafka-confirmed expected IDs are missing",
    )
    parser.add_argument(
        "--fail-on-any",
        action="store_true",
        help="exit 2 on missing IDs, unexpected rows, or input collisions",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.no_probe_exclusion:
        prefixes: list[str] = list(args.exclude_camera_prefix)
    else:
        prefixes = list(DEFAULT_PROBE_PREFIXES) + list(args.exclude_camera_prefix)

    try:
        report = analyze(
            args.expected,
            args.database_url,
            exclude_camera_prefixes=prefixes,
            metrics_patterns=args.metrics_glob,
            max_list=args.max_list,
        )
    except Exception as exc:
        print(f"analyze_storage: {safe_error(exc, args.database_url)}", file=sys.stderr)
        return 2

    if args.output:
        destination = _write_json(report, args.output)
        print(f"report: {destination}")
        print(json.dumps(report["counts"], indent=2))
        print(f"verdict: {report['verdict']}")
    else:
        print(json.dumps(json_safe(report), indent=2))

    if args.fail_on_any:
        counts = report["counts"]
        if (
            counts["missing_expected_event_ids"]
            or counts["unexpected_stored_rows"]
            or counts["input_collisions"]
        ):
            return 2
    elif args.fail_on_loss and report["counts"]["missing_expected_event_ids"]:
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
