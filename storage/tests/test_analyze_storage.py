from __future__ import annotations

import uuid
from datetime import datetime, timezone

from storage.scripts.analyze_storage import (
    StoredEvent,
    build_report,
    camera_sequence_report,
)
from storage.scripts.manifest import ExpectedEvent, ExpectedManifest, PartitionWatermark


def expected_event(
    *,
    camera_id="CAM-0001",
    sequence=1,
    severity="low",
    event_type="overspeeding",
    event_id=None,
):
    return ExpectedEvent(
        event_id=event_id or str(uuid.uuid4()),
        camera_id=camera_id,
        sequence=sequence,
        event_type=event_type,
        severity=severity,
        detected_at="2026-01-01T00:00:00+00:00",
        confidence=0.9,
        partition=0,
        offset=sequence - 1,
    )


def stored_event(event: ExpectedEvent, *, processed_by="worker-1") -> StoredEvent:
    return StoredEvent(
        event_id=event.event_id,
        camera_id=event.camera_id,
        sequence=event.sequence,
        event_type=event.event_type,
        severity=event.severity,
        detected_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        processed_at=datetime(2026, 1, 1, 0, 0, 1, tzinfo=timezone.utc),
        processed_by=processed_by,
    )


def manifest(events, collisions=()):
    return ExpectedManifest(
        run_id="run-1",
        topic="p3-run-1",
        captured_at="2026-01-01T00:00:00+00:00",
        bootstrap_servers="localhost:9092",
        partitions=(PartitionWatermark(0, 0, len(events)),),
        events=tuple(events),
        input_collisions=tuple(collisions),
    )


def rows(*, missing=(), stored=(), unexpected=(), excluded_probe_rows=0):
    return {
        "missing_rows": list(missing),
        "stored_rows": list(stored),
        "unexpected_rows": list(unexpected),
        "excluded_probe_rows": excluded_probe_rows,
    }


def test_complete_report_names_no_missing_ids():
    events = [
        expected_event(sequence=1),
        expected_event(sequence=2, severity="critical"),
    ]
    report = build_report(
        manifest(events),
        rows(stored=[stored_event(event) for event in events]),
        database_label="localhost/test",
        expected_path="expected.json",
    )
    assert report["verdict"] == "complete"
    assert report["counts"]["missing_expected_event_ids"] == 0
    assert report["counts"]["critical_missing"] == 0
    assert report["missing_event_ids"] == []


def test_missing_expected_id_and_critical_loss_are_named():
    kept = expected_event(sequence=1)
    lost = expected_event(sequence=2, severity="critical")
    report = build_report(
        manifest([kept, lost]),
        rows(stored=[stored_event(kept)]),
        database_label="localhost/test",
        expected_path="expected.json",
    )
    assert report["verdict"] == "missing_expected_ids"
    assert report["counts"]["missing_expected_event_ids"] == 1
    assert report["counts"]["critical_missing"] == 1
    assert report["missing_event_ids"][0]["event_id"] == lost.event_id
    assert report["critical_missing"][0]["event_id"] == lost.event_id


def test_input_collision_loser_is_not_counted_as_storage_loss():
    first = expected_event(sequence=7, event_id=str(uuid.uuid4()))
    second = expected_event(sequence=7, event_id=str(uuid.uuid4()))
    collision = {
        "camera_id": "CAM-0001",
        "sequence": 7,
        "event_ids": sorted([first.event_id, second.event_id]),
    }
    report = build_report(
        manifest([first, second], collisions=[collision]),
        rows(stored=[stored_event(first)]),
        database_label="localhost/test",
        expected_path="expected.json",
    )
    assert report["counts"]["missing_expected_event_ids"] == 0
    assert report["counts"]["input_conflict_missing_event_ids"] == 1
    assert report["verdict"] == "complete"


def test_unexpected_rows_are_reported_without_claiming_loss():
    event = expected_event(sequence=1)
    stranger = stored_event(expected_event(camera_id="OTHER", sequence=1))
    report = build_report(
        manifest([event]),
        rows(stored=[stored_event(event)], unexpected=[stranger]),
        database_label="localhost/test",
        expected_path="expected.json",
    )
    assert report["verdict"] == "complete_with_unexpected_rows"
    assert report["counts"]["missing_expected_event_ids"] == 0
    assert report["counts"]["unexpected_stored_rows"] == 1
    assert report["unexpected_event_ids"][0]["camera_id"] == "OTHER"


def test_probe_rows_are_counted_as_excluded():
    event = expected_event(sequence=1)
    report = build_report(
        manifest([event]),
        rows(stored=[stored_event(event)], excluded_probe_rows=17),
        database_label="localhost/test",
        expected_path="expected.json",
    )
    assert report["counts"]["excluded_probe_rows"] == 17


def test_max_list_truncates_but_keeps_true_counts():
    events = [expected_event(sequence=index) for index in range(1, 6)]
    report = build_report(
        manifest(events),
        rows(),
        database_label="localhost/test",
        expected_path="expected.json",
        max_list=2,
    )
    assert report["counts"]["missing_expected_event_ids"] == 5
    assert len(report["missing_event_ids"]) == 2
    assert report["missing_event_ids_truncated"] is True


def test_camera_sequence_report_distinguishes_leading_trailing_and_gaps():
    expected = [
        expected_event(sequence=1),
        expected_event(sequence=3),
    ]
    stored = [
        stored_event(expected_event(sequence=1)),
        stored_event(expected_event(sequence=2)),
    ]
    report = {row["camera_id"]: row for row in camera_sequence_report(expected, stored)}
    camera = report["CAM-0001"]
    assert camera["missing_expected_sequences"] == [3]
    assert camera["unexpected_sequences"] == [2]
    assert camera["expected_gaps"] == [2]
    assert camera["stored_gaps"] == []
