"""What processing means in this pipeline.

A worker that only parses JSON and forwards it is effectively instant, which
would make the scaling curve measure Kafka and the network rather than the
number of workers. This module is a small but real transform, with a
configurable cost so the worker behaves like one doing actual work.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone

from events.schema import EVENT_TYPES, SEVERITIES, TrafficEvent

# Events at or above this rank must not be lost; they are what the durability
# experiment is about. Derived from the position of "high" so that inserting a
# new severity level shifts it automatically.
CRITICAL_RANK = SEVERITIES.index("high")


class ValidationError(ValueError):
    """An event that parsed as JSON but is not usable.

    Subclasses ValueError so a caller that does not care about the
    distinction can catch the broader type.
    """


def validate(event: TrafficEvent) -> None:
    """Reject events the storage layer could not store meaningfully.

    These checks mirror the constraints on the events table, so a row that
    passes here should never be rejected by the database. Catching it in the
    worker keeps one bad event from stalling a partition on a write error.
    """
    # Without a camera_id there is no partition key and no way to order the
    # event against its neighbours.
    if not event.camera_id:
        raise ValidationError("missing camera_id")

    # The events table has a matching CHECK constraint. Rejecting an unknown
    # type here keeps a bad event from stalling its partition on a write error.
    if event.event_type not in EVENT_TYPES:
        raise ValidationError(f"unknown event_type {event.event_type!r}")

    # An unknown severity would break is_critical below, which looks the value
    # up by position.
    if event.severity not in SEVERITIES:
        raise ValidationError(f"unknown severity {event.severity!r}")

    # A detector reporting confidence outside 0..1 is malfunctioning.
    if not 0.0 <= event.confidence <= 1.0:
        raise ValidationError(f"confidence out of range: {event.confidence}")


def is_critical(event: TrafficEvent) -> bool:
    """True for "high" and "critical". Assumes validate has already run."""
    return SEVERITIES.index(event.severity) >= CRITICAL_RANK


def process(event: TrafficEvent, worker_id: str, cost_seconds: float = 0.0) -> TrafficEvent:
    """Validate the event, stamp it, and return it.

    The event is modified in place and also returned, so the caller can write
    `event = process(event, ...)` without wondering whether it got a copy.

    processed_by is what makes a takeover visible in the stored rows: after a
    crash, the same partition's events start carrying a different worker id.
    """
    validate(event)

    if cost_seconds > 0:
        # A busy-wait rather than sleep. Sleeping releases the GIL, which
        # would let one process handle far more events than a worker doing
        # real CPU-bound work, and the scaling experiment depends on a worker
        # actually occupying a core.
        deadline = time.perf_counter() + cost_seconds
        while time.perf_counter() < deadline:
            pass

    # UTC with an explicit offset, since workers may run in different regions
    # and a naive local timestamp could not be compared across them. This is a
    # record of when processing happened; ordering comes from Kafka offsets
    # and never from these clocks.
    event.processed_at = datetime.now(timezone.utc).isoformat()
    event.processed_by = worker_id
    return event
