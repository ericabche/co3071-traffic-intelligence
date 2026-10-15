"""Synthetic CCTV/AI event generator.

Stands in for the detection model. The distributed system cannot tell the
difference, which is the whole point of the scope boundary: swapping these
events for a real detector's output would change nothing downstream.
"""

from __future__ import annotations

import random
import time
from typing import Iterator

from events.schema import EVENT_TYPES, SEVERITIES, TrafficEvent

# Accidents are rare, routine violations are common. Weighting makes the
# dashboard look like real traffic rather than uniform noise.
# The numbers are relative, not percentages -- they do not need to sum to 100.
TYPE_WEIGHTS = {
    "accident": 2,
    "overspeeding": 45,
    "no_helmet": 35,
    "wrong_way": 8,
    "illegal_stop": 10,
}

# Severity is constrained by type: an accident is never "low", a missing helmet
# is never "critical". Keeps the critical-event count plausible, which matters
# because those are the events the durability experiment is about.
SEVERITY_BY_TYPE = {
    "accident": ("high", "critical"),
    "overspeeding": ("low", "medium", "high"),
    "no_helmet": ("low", "medium"),
    "wrong_way": ("medium", "high"),
    "illegal_stop": ("low", "medium"),
}


class EventGenerator:
    def __init__(self, camera_count: int, events_per_second: float, seed: int | None = None):
        # Zero-padded ids sort correctly as strings, which keeps dashboard and
        # log output readable once there are more than ten cameras.
        self.camera_ids = [f"CAM-{i:04d}" for i in range(camera_count)]
        self.events_per_second = events_per_second

        # A fixed seed makes a run reproducible: the same seed produces the
        # same event stream, so two experiment runs differ only in the variable
        # under test (worker count, partition count) and not in their input.
        # Pass a seed whenever a result goes in the report.
        self.rng = random.Random(seed)

        # Per-camera counter: lets the sink detect gaps as well as duplicates.
        # Duplicates show up as a repeated event_id, gaps as a missing sequence
        # number -- the two failure modes of at-least-once and at-most-once.
        self._sequence = {cam: 0 for cam in self.camera_ids}

    def _next(self) -> TrafficEvent:
        # Cameras are picked uniformly, so partitions fill roughly evenly.
        # Real traffic is skewed -- a few busy junctions produce most events --
        # and weighting cameras here would create hot partitions. That is a
        # genuine distributed-systems effect worth demonstrating if there is
        # time, but it would confound the baseline scaling experiment.
        camera_id = self.rng.choice(self.camera_ids)
        self._sequence[camera_id] += 1

        # list(TYPE_WEIGHTS) is the keys; weights must line up with it in order,
        # which dicts guarantee in Python 3.7+.
        event_type = self.rng.choices(
            list(TYPE_WEIGHTS), weights=list(TYPE_WEIGHTS.values()), k=1
        )[0]
        severity = self.rng.choice(SEVERITY_BY_TYPE[event_type])

        return TrafficEvent.new(
            camera_id=camera_id,
            sequence=self._sequence[camera_id],
            event_type=event_type,
            severity=severity,
            # Never below ~0.6: a real detector's low-confidence hits are
            # filtered out before they ever reach a message queue.
            confidence=round(self.rng.uniform(0.62, 0.99), 3),
            # Scattered around central Ho Chi Minh City so the dashboard map
            # looks like one city rather than points across the globe.
            location={
                "lat": round(10.77 + self.rng.uniform(-0.05, 0.05), 6),
                "lon": round(106.69 + self.rng.uniform(-0.05, 0.05), 6),
            },
        )

    def stream(self, limit: int | None = None) -> Iterator[TrafficEvent]:
        """Yield events, paced to roughly events_per_second.

        limit caps the number of events and is mainly for tests; leave it None
        to run until the caller stops consuming.

        Pacing is deliberately simple: if the target rate is higher than this
        loop can produce, it yields as fast as it can and the sleep is skipped.
        Check the generator's own emitted rate against the target before
        trusting any scaling experiment -- if the generator cannot keep up,
        the experiment is measuring the generator.
        """
        interval = 1.0 / self.events_per_second if self.events_per_second > 0 else 0.0
        produced = 0

        # perf_counter, not time(): it is monotonic, so an NTP correction or a
        # clock change mid-run cannot make the pacing jump.
        next_due = time.perf_counter()

        while limit is None or produced < limit:
            yield self._next()
            produced += 1

            # Schedule against a running deadline rather than sleeping a fixed
            # interval each turn -- otherwise the time spent generating the
            # event is added to every gap and the real rate drifts low.
            next_due += interval
            delay = next_due - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
            else:
                # Behind schedule: don't accumulate debt, just carry on.
                # Without this reset, a brief stall would be "repaid" by a
                # burst of events with no sleep at all.
                next_due = time.perf_counter()


# Fail at import, not halfway through a run: these catch the case where someone
# adds an event type or renames a severity in schema.py without updating the
# two tables above.
assert set(TYPE_WEIGHTS) == set(EVENT_TYPES)
assert all(s in SEVERITIES for vals in SEVERITY_BY_TYPE.values() for s in vals)