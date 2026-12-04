"""Generator tests, mostly about reproducibility.

Experiment runs are only comparable if the input stream is identical between
them. That claim rests entirely on the seed, so it is tested here rather than
assumed.
"""

from __future__ import annotations

from events.generator import SEVERITY_BY_TYPE, TYPE_WEIGHTS, EventGenerator
from events.schema import EVENT_TYPES, SEVERITIES


def _fields(events):
    return [(e.camera_id, e.event_type, e.severity, e.confidence) for e in events]


def test_same_seed_produces_the_same_stream():
    """Two runs with one seed differ only in the variable under test.

    Without this, a scaling result could move because the input moved, and
    nobody would be able to tell the difference.
    """
    first = list(EventGenerator(camera_count=10, events_per_second=0, seed=42).stream(limit=50))
    second = list(EventGenerator(camera_count=10, events_per_second=0, seed=42).stream(limit=50))

    assert _fields(first) == _fields(second)


def test_different_seeds_produce_different_streams():
    """Guards against a seed that is accepted but never actually used."""
    first = list(EventGenerator(camera_count=10, events_per_second=0, seed=1).stream(limit=50))
    second = list(EventGenerator(camera_count=10, events_per_second=0, seed=2).stream(limit=50))

    assert _fields(first) != _fields(second)


def test_event_ids_are_unique_even_with_a_fixed_seed():
    """The seed fixes which events are generated, never their identity.

    A reproducible run that also reused event_ids would make every replay
    look like a duplicate to the sink.
    """
    events = list(EventGenerator(camera_count=5, events_per_second=0, seed=7).stream(limit=200))

    assert len({e.event_id for e in events}) == 200


def test_sequence_increments_per_camera_without_gaps():
    """Gap detection in storage reads these numbers, so they must be dense.

    A missing sequence number has to mean a lost event, not a generator that
    skipped one.
    """
    events = list(EventGenerator(camera_count=3, events_per_second=0, seed=11).stream(limit=300))

    by_camera: dict[str, list[int]] = {}
    for event in events:
        by_camera.setdefault(event.camera_id, []).append(event.sequence)

    for sequences in by_camera.values():
        assert sequences == list(range(1, len(sequences) + 1))


def test_severity_is_constrained_by_event_type():
    """An accident is never "low"; a missing helmet is never "critical".

    The critical-event count is what the durability experiment reports on, so
    it has to stay plausible rather than uniform.
    """
    events = list(EventGenerator(camera_count=8, events_per_second=0, seed=3).stream(limit=500))

    for event in events:
        assert event.severity in SEVERITY_BY_TYPE[event.event_type]


def test_generated_values_stay_inside_the_validation_contract():
    """Everything the generator emits must pass worker-side validation."""
    events = list(EventGenerator(camera_count=8, events_per_second=0, seed=5).stream(limit=300))

    for event in events:
        assert event.event_type in EVENT_TYPES
        assert event.severity in SEVERITIES
        assert 0.0 <= event.confidence <= 1.0
        assert event.camera_id
        assert set(event.location) == {"lat", "lon"}


def test_limit_bounds_the_stream():
    """stream(limit=n) exists for tests; an off-by-one here would skew them."""
    assert len(list(EventGenerator(camera_count=4, events_per_second=0, seed=1).stream(limit=0))) == 0
    assert len(list(EventGenerator(camera_count=4, events_per_second=0, seed=1).stream(limit=17))) == 17


def test_weight_and_severity_tables_cover_every_event_type():
    """The import-time assertions, restated so a failure names the cause."""
    assert set(TYPE_WEIGHTS) == set(EVENT_TYPES)
    assert set(SEVERITY_BY_TYPE) == set(EVENT_TYPES)
