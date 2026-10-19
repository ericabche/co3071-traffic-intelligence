"""Synthetic CCTV detection generator.

Stands in for the detection model. Nothing downstream can tell the difference,
which is the point of the scope boundary: replacing these events with a real
detector's output would leave the distributed architecture unchanged.
"""

from __future__ import annotations

import random
import time
from typing import Iterator

from events.schema import EVENT_TYPES, SEVERITIES, TrafficEvent

# Relative weights, not percentages. Accidents are rare and routine violations
# common, so the stream resembles real traffic rather than uniform noise.
TYPE_WEIGHTS = {
    "accident": 2,
    "overspeeding": 45,
    "no_helmet": 35,
    "wrong_way": 8,
    "illegal_stop": 10,
}

# Severity is constrained by type: an accident is never "low", a missing
# helmet never "critical". This keeps the critical-event count plausible,
# and critical events are what the durability experiment is about.
SEVERITY_BY_TYPE = {
    "accident": ("high", "critical"),
    "overspeeding": ("low", "medium", "high"),
    "no_helmet": ("low", "medium"),
    "wrong_way": ("medium", "high"),
    "illegal_stop": ("low", "medium"),
}


class EventGenerator:
    """Produces TrafficEvents at a configurable rate.

    Pass a seed for any run whose numbers go in the report: the same seed
    produces the same event stream, so two runs differ only in the variable
    under test and not in their input.
    """

    def __init__(self, camera_count: int, events_per_second: float, seed: int | None = None):
        # Zero-padded so camera ids sort correctly as strings in logs.
        self.camera_ids = [f"CAM-{i:04d}" for i in range(camera_count)]
        self.events_per_second = events_per_second
        self.rng = random.Random(seed)

        # Per-camera counter. A repeated event_id is a duplicate; a missing
        # sequence number is a gap. The two failure modes of at-least-once
        # and at-most-once delivery.
        self._sequence = {cam: 0 for cam in self.camera_ids}

    def _next(self) -> TrafficEvent:
        # Cameras are chosen uniformly, so partitions fill evenly. Real
        # traffic is skewed and would create hot partitions, which is a
        # genuine effect worth demonstrating separately but would confound
        # the baseline scaling measurement.
        camera_id = self.rng.choice(self.camera_ids)
        self._sequence[camera_id] += 1

        # list(TYPE_WEIGHTS) yields the keys; the weights line up with them
        # because dicts preserve insertion order.
        event_type = self.rng.choices(
            list(TYPE_WEIGHTS), weights=list(TYPE_WEIGHTS.values()), k=1
        )[0]
        severity = self.rng.choice(SEVERITY_BY_TYPE[event_type])

        return TrafficEvent.new(
            camera_id=camera_id,
            sequence=self._sequence[camera_id],
            event_type=event_type,
            severity=severity,
            # Never below about 0.6: a real detector's low-confidence hits are
            # filtered out before they reach a message queue.
            confidence=round(self.rng.uniform(0.62, 0.99), 3),
            # Scattered across central Ho Chi Minh City, so a map of the
            # events shows one city rather than points around the globe.
            location={
                "lat": round(10.77 + self.rng.uniform(-0.05, 0.05), 6),
                "lon": round(106.69 + self.rng.uniform(-0.05, 0.05), 6),
            },
        )

    def stream(self, limit: int | None = None) -> Iterator[TrafficEvent]:
        """Yield events, paced to approximately events_per_second.

        limit caps the number produced and exists for tests; leave it None to
        run until the caller stops consuming.

        If the target rate exceeds what this loop can produce, events are
        yielded as fast as possible and the sleep is skipped. Compare the
        rate actually emitted against the target before trusting a scaling
        result: a generator that cannot keep up is what the run measured.
        """
        interval = 1.0 / self.events_per_second if self.events_per_second > 0 else 0.0
        produced = 0

        # Monotonic, so an NTP correction mid-run cannot disturb the pacing.
        next_due = time.perf_counter()

        while limit is None or produced < limit:
            yield self._next()
            produced += 1

            # Scheduled against a running deadline rather than a fixed sleep
            # each turn, which would add the generation time to every gap and
            # drift below the target rate.
            next_due += interval
            delay = next_due - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
            else:
                # Behind schedule. Resetting the deadline prevents a stall
                # from being repaid as a burst with no sleep at all.
                next_due = time.perf_counter()


# Fail at import rather than mid-run if an event type or severity is added to
# schema.py without updating the two tables above.
assert set(TYPE_WEIGHTS) == set(EVENT_TYPES)
assert all(s in SEVERITIES for vals in SEVERITY_BY_TYPE.values() for s in vals)
