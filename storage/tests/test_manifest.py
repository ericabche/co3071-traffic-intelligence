from __future__ import annotations

import json
import uuid

import pytest

from storage.scripts.manifest import (
    AuditRecord,
    ExpectedManifest,
    ManifestError,
    PartitionWatermark,
    build_manifest,
    load_manifest,
    save_manifest,
)


def payload(**overrides):
    values = {
        "event_id": str(uuid.uuid4()),
        "camera_id": "CAM-0001",
        "sequence": 1,
        "event_type": "overspeeding",
        "severity": "low",
        "detected_at": "2026-01-01T00:00:00+00:00",
        "confidence": 0.9,
    }
    values.update(overrides)
    return values


def build(records, watermarks=None):
    return build_manifest(
        run_id="run-1",
        topic="p3-run-1",
        captured_at="2026-01-01T00:00:00+00:00",
        bootstrap_servers="localhost:9092",
        watermarks=watermarks
        or [PartitionWatermark(0, 0, 2), PartitionWatermark(1, 0, 1)],
        records=records,
    )


def test_build_manifest_counts_expected_and_malformed():
    records = [
        AuditRecord(0, 0, payload(sequence=1)),
        AuditRecord(0, 1, payload(sequence=2, severity="critical")),
        AuditRecord(1, 0, None, "not-json"),
    ]
    manifest = build(records)

    assert manifest.expected_ids() == frozenset(
        record.payload["event_id"] for record in records[:2]
    )
    summary = manifest.summary()
    assert summary["records_consumed"] == 3
    assert summary["valid_records"] == 2
    assert summary["unique_event_ids"] == 2
    assert summary["malformed_records"] == 1
    assert summary["critical_events"] == 1
    assert manifest.malformed[0].error == "not-json"


def test_build_manifest_reports_duplicate_event_ids_and_input_collisions():
    repeated = str(uuid.uuid4())
    first = str(uuid.uuid4())
    second = str(uuid.uuid4())
    records = [
        AuditRecord(0, 0, payload(event_id=repeated, sequence=1)),
        AuditRecord(0, 1, payload(event_id=repeated, sequence=1)),
        AuditRecord(1, 0, payload(event_id=first, camera_id="CAM-0002", sequence=7)),
        AuditRecord(0, 2, payload(event_id=second, camera_id="CAM-0002", sequence=7)),
    ]
    manifest = build(
        records,
        watermarks=[PartitionWatermark(0, 0, 3), PartitionWatermark(1, 0, 1)],
    )

    assert manifest.duplicate_event_id_records == 1
    assert len(manifest.input_collisions) == 1
    collision = manifest.input_collisions[0]
    assert collision["camera_id"] == "CAM-0002"
    assert collision["sequence"] == 7
    assert collision["event_ids"] == sorted([first, second])
    assert manifest.conflict_event_ids() == frozenset({first, second})


def test_build_manifest_rejects_incomplete_capture():
    with pytest.raises(ManifestError, match="incomplete capture"):
        build(
            [AuditRecord(0, 0, payload())],
            watermarks=[PartitionWatermark(0, 0, 2)],
        )


def test_build_manifest_rejects_duplicate_and_out_of_range_offsets():
    record = AuditRecord(0, 0, payload())
    with pytest.raises(ManifestError, match="duplicate record offset"):
        build(
            [record, record],
            watermarks=[PartitionWatermark(0, 0, 2)],
        )
    with pytest.raises(ManifestError, match="outside captured watermark"):
        build(
            [AuditRecord(0, 5, payload())],
            watermarks=[PartitionWatermark(0, 0, 1)],
        )


def test_invalid_event_payloads_are_malformed_not_expected():
    bad_uuid = payload(event_id="not-a-uuid")
    empty_camera = payload(camera_id="")
    bad_confidence = payload(confidence=1.5)
    missing_field = payload()
    missing_field.pop("event_type")
    bad_type = payload(event_type="speeding")
    bad_severity = payload(severity="urgent")
    bad_detected = payload(detected_at="yesterday")
    records = [
        AuditRecord(0, 0, bad_uuid),
        AuditRecord(0, 1, empty_camera),
        AuditRecord(0, 2, bad_confidence),
        AuditRecord(0, 3, missing_field),
        AuditRecord(0, 4, bad_type),
        AuditRecord(0, 5, bad_severity),
        AuditRecord(0, 6, bad_detected),
    ]
    manifest = build(
        records,
        watermarks=[PartitionWatermark(0, 0, 7)],
    )
    assert manifest.events == ()
    assert len(manifest.malformed) == 7
    assert all(record.error for record in manifest.malformed)


def test_manifest_round_trip(tmp_path):
    records = [
        AuditRecord(0, 0, payload(sequence=1)),
        AuditRecord(0, 1, payload(sequence=2, camera_id="CAM-0002")),
    ]
    manifest = build(
        records,
        watermarks=[PartitionWatermark(0, 0, 2)],
    )
    destination = save_manifest(manifest, tmp_path / "expected.json")
    loaded = load_manifest(destination)

    assert loaded == manifest
    raw = json.loads(destination.read_text(encoding="utf-8"))
    assert raw["manifest_version"] == 1
    assert raw["summary"]["unique_event_ids"] == 2


def test_load_manifest_rejects_bad_files(tmp_path):
    bad_json = tmp_path / "bad.json"
    bad_json.write_text("{nope", encoding="utf-8")
    with pytest.raises(ManifestError, match="not valid JSON"):
        load_manifest(bad_json)

    wrong_version = tmp_path / "version.json"
    wrong_version.write_text(
        json.dumps({"manifest_version": 99, "run_id": "x", "topic": "t"}),
        encoding="utf-8",
    )
    with pytest.raises(ManifestError, match="unsupported manifest_version"):
        load_manifest(wrong_version)
