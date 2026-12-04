"""Wire-format tests for the event contract.

schema.py is the one module the producer, the workers and the storage table
all depend on, so a change that breaks serialization breaks every component
at once. These tests fail loudly when that happens.
"""

from __future__ import annotations

import json

import pytest

from events.schema import EVENT_TYPES, SEVERITIES, TrafficEvent


def test_round_trip_preserves_every_field(make_event):
    """A serialized event must deserialize back to an equal event.

    The worker reconstructs events from Kafka bytes with from_json, so any
    field that does not survive the trip is silently lost before it ever
    reaches storage.
    """
    original = make_event()

    restored = TrafficEvent.from_json(original.to_json())

    assert restored == original


def test_round_trip_preserves_the_detected_at_instant(make_event):
    """Timestamps keep their offset rather than being normalized to UTC."""
    original = make_event(detected_at="2026-01-01T12:00:00+05:30")

    restored = TrafficEvent.from_json(original.to_json())

    assert restored.detected_at == "2026-01-01T12:00:00+05:30"


def test_json_carries_the_columns_storage_expects(make_event):
    """The ten keys the events table has columns for, and no surprises.

    A field added here without a migration would be dropped on write; a field
    renamed here would break the insert.
    """
    payload = json.loads(make_event().to_json())

    assert set(payload) == {
        "event_id",
        "camera_id",
        "sequence",
        "event_type",
        "severity",
        "detected_at",
        "confidence",
        "location",
        "processed_at",
        "processed_by",
    }


def test_unprocessed_event_has_null_worker_fields():
    """processed_at and processed_by are the worker's to fill in.

    Storage relies on them being absent until an event has been handled.
    """
    event = TrafficEvent.new(
        camera_id="CAM-0001",
        sequence=1,
        event_type="accident",
        severity="high",
        confidence=0.9,
    )

    assert event.processed_at is None
    assert event.processed_by is None


def test_key_is_the_camera_id(make_event):
    """Partitioning by camera_id is what preserves per-camera ordering.

    If this ever returned something else, events from one camera would spread
    across partitions and the ordering guarantee would quietly disappear.
    """
    event = make_event(camera_id="CAM-0042")

    assert event.key() == b"CAM-0042"


def test_new_assigns_a_distinct_event_id():
    """event_id is the deduplication key, so two events must never share one."""
    ids = {
        TrafficEvent.new(
            camera_id="CAM-0001",
            sequence=n,
            event_type="accident",
            severity="high",
            confidence=0.9,
        ).event_id
        for n in range(100)
    }

    assert len(ids) == 100


@pytest.mark.parametrize("severity", SEVERITIES)
def test_severity_ordering_is_least_to_most_serious(severity):
    """processing.is_critical compares positions in SEVERITIES.

    Sorting that tuple alphabetically would silently change which events
    count as critical, so the order is pinned here.
    """
    assert SEVERITIES.index("low") < SEVERITIES.index("medium")
    assert SEVERITIES.index("medium") < SEVERITIES.index("high")
    assert SEVERITIES.index("high") < SEVERITIES.index("critical")
    assert severity in SEVERITIES


def test_event_types_are_unique():
    assert len(set(EVENT_TYPES)) == len(EVENT_TYPES)
