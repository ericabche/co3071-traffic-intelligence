from __future__ import annotations

import uuid

import pytest

from storage.scripts.analyze_storage import analyze
from storage.scripts.manifest import (
    AuditRecord,
    PartitionWatermark,
    build_manifest,
    save_manifest,
)

pytestmark = pytest.mark.integration

INSERT_SQL = """
INSERT INTO events (
    event_id, camera_id, sequence, event_type, severity, detected_at,
    confidence, location, processed_at, processed_by
) VALUES (
    %s::uuid, %s, %s, %s, %s, %s::timestamptz,
    0.9, '{}'::jsonb, %s::timestamptz, %s
)
"""


def payload(camera_id, sequence, severity="low"):
    return {
        "event_id": str(uuid.uuid4()),
        "camera_id": camera_id,
        "sequence": sequence,
        "event_type": "overspeeding",
        "severity": severity,
        "detected_at": "2026-01-01T00:00:00+00:00",
        "confidence": 0.9,
    }


def test_analyze_storage_reports_missing_ids_and_excludes_probe_rows(
    tmp_path, db, test_database_url
):
    conn, cameras = db
    camera = f"storage-it-{uuid.uuid4()}"
    probe_camera = f"probe-storage-it-{uuid.uuid4()}"
    cameras.extend([camera, probe_camera])

    first = payload(camera, 1)
    second = payload(camera, 2, severity="critical")
    missing = payload(camera, 3, severity="critical")
    probe = payload(probe_camera, 1)

    for row in (first, second, probe):
        with conn.cursor() as cur:
            cur.execute(
                INSERT_SQL,
                (
                    row["event_id"],
                    row["camera_id"],
                    row["sequence"],
                    row["event_type"],
                    row["severity"],
                    row["detected_at"],
                    "2026-01-01T00:00:01+00:00",
                    "worker-test",
                ),
            )

    manifest = build_manifest(
        run_id="integration-run",
        topic="p3-integration-run",
        captured_at="2026-01-01T00:00:00+00:00",
        bootstrap_servers="localhost:9092",
        watermarks=[PartitionWatermark(0, 0, 3)],
        records=[
            AuditRecord(0, 0, first),
            AuditRecord(0, 1, second),
            AuditRecord(0, 2, missing),
        ],
    )
    expected_path = save_manifest(manifest, tmp_path / "expected.json")

    report = analyze(
        str(expected_path),
        test_database_url,
        exclude_camera_prefixes=("probe-",),
        max_list=10,
    )

    assert report["counts"]["expected_unique_event_ids"] == 3
    assert report["counts"]["missing_expected_event_ids"] == 1
    assert report["counts"]["critical_missing"] == 1
    assert report["missing_event_ids"][0]["event_id"] == missing["event_id"]
    assert report["counts"]["excluded_probe_rows"] >= 1
    assert report["verdict"] == "missing_expected_ids"
    camera_report = {
        item["camera_id"]: item for item in report["camera_sequence"]
    }[camera]
    assert camera_report["missing_expected_sequences"] == [3]
