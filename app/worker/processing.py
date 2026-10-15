"""What "processing" actually means in this pipeline.

A worker that only parses JSON and forwards it is effectively instant. Then the
scaling curve measures Kafka and the network rather than the number of workers,
and an examiner asking "what do your workers do?" has no answer. This module is
deliberately a real (if small) transform with a configurable cost.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone

from events.schema import SEVERITIES, TrafficEvent

# Events at or above this rank are the ones that must not be lost. They are
# what the durability experiment is about.
#
# Computed from the position of "high" in SEVERITIES rather than hard-coded, so
# inserting a new level into that tuple shifts this automatically. It does mean
# SEVERITIES must stay ordered least-to-most serious.
CRITICAL_RANK = SEVERITIES.index("high")


class ValidationError(ValueError):
    """Raised for an event that parsed as JSON but makes no sense.

    Subclasses ValueError so a caller that does not care about the distinction
    can catch the broader type.
    """


def validate(event: TrafficEvent) -> None:
    """Reject events the storage layer could not store meaningfully.

    These three checks mirror the constraints Person 3's table will carry, so a
    row that passes here should never be rejected by the database. Catching it
    at the worker keeps a bad event from stalling a partition on a DB error.
    """
    # Without a camera_id there is no partition key and no way to order the
    # event against its neighbours.
    if not event.camera_id:
        raise ValidationError("missing camera_id")
    # An unknown severity would break is_critical() below, since .index()
    # raises on a value that is not in the tuple.
    if event.severity not in SEVERITIES:
        raise ValidationError(f"unknown severity {event.severity!r}")
    # A detector reporting a confidence outside 0..1 is malfunctioning.
    if not 0.0 <= event.confidence <= 1.0:
        raise ValidationError(f"confidence out of range: {event.confidence}")


def is_critical(event: TrafficEvent) -> bool:
    """True for "high" and "critical" -- the events durability is about.

    Assumes validate() has already run; .index() raises on an unknown severity.
    """
    return SEVERITIES.index(event.severity) >= CRITICAL_RANK


def process(event: TrafficEvent, worker_id: str, cost_seconds: float = 0.0) -> TrafficEvent:
    """Validate, enrich, and stamp the event with who handled it.

    processed_by is what lets you see, in the stored rows, that a different
    worker picked up a partition after a crash.

    The event is modified in place and also returned, so the caller can write
    `event = process(event, ...)` without wondering whether it got a copy.
    """
    validate(event)

    if cost_seconds > 0:
        # Busy-wait rather than sleep: sleeping yields the GIL and would let a
        # single process handle far more events than a real CPU-bound worker.
        # The whole point is to occupy a core the way real work would, so that
        # adding workers is what makes throughput go up.
        deadline = time.perf_counter() + cost_seconds
        while time.perf_counter() < deadline:
            pass

    # UTC with an explicit offset: workers may run in different regions, and a
    # naive local timestamp would be impossible to compare across them. This is
    # a record of when processing happened, not something the system makes
    # decisions on -- ordering comes from Kafka offsets, never from clocks.
    event.processed_at = datetime.now(timezone.utc).isoformat()
    event.processed_by = worker_id
    return event