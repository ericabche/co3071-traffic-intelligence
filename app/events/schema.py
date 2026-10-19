"""The event contract shared by the generator, the workers and storage.

Changing this module means changing the producer, the worker and the database
schema together, so it is settled before anything is written against it.

Storage requirements:

    Always present      event_id, camera_id, sequence, event_type, severity,
                        detected_at, confidence
    May be empty        location — an empty dict when the camera has no
                        fixed coordinates
    Null until handled  processed_at, processed_by

event_id carries the UNIQUE constraint and is what deduplication uses.
(camera_id, sequence) is also unique and is what gap detection checks.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

EVENT_TYPES = (
    "accident",
    "overspeeding",
    "no_helmet",
    "wrong_way",
    "illegal_stop",
)

# Ordered least to most serious. processing.py compares positions in this
# tuple to decide which events are critical, so the order is load-bearing.
SEVERITIES = ("low", "medium", "high", "critical")


@dataclass
class TrafficEvent:
    """One synthetic detection from the black-box AI on one camera.

    event_id and sequence are assigned at generation time rather than derived
    from a timestamp. Clocks across nodes disagree, so a timestamp-derived id
    would differ when an event is reprocessed — precisely when it has to
    match. These two fields make deduplication a unique constraint on
    event_id, and gap detection a check for a missing sequence number.
    """

    event_id: str
    camera_id: str
    sequence: int
    event_type: str
    severity: str
    detected_at: str
    confidence: float
    location: dict = field(default_factory=dict)

    # Filled in by the worker, not the generator.
    processed_at: str | None = None
    processed_by: str | None = None

    @staticmethod
    def new(
        camera_id: str,
        sequence: int,
        event_type: str,
        severity: str,
        confidence: float,
        location: dict | None = None,
    ) -> TrafficEvent:
        return TrafficEvent(
            event_id=str(uuid.uuid4()),
            camera_id=camera_id,
            sequence=sequence,
            event_type=event_type,
            severity=severity,
            detected_at=datetime.now(timezone.utc).isoformat(),
            confidence=confidence,
            location=location or {},
        )

    def to_json(self) -> bytes:
        return json.dumps(asdict(self)).encode("utf-8")

    @staticmethod
    def from_json(raw: bytes) -> TrafficEvent:
        return TrafficEvent(**json.loads(raw.decode("utf-8")))

    def key(self) -> bytes:
        """Partition key.

        Keying on camera_id places every event from one camera on the same
        partition, which is what preserves per-camera ordering. Unkeyed
        messages are spread round-robin and no ordering guarantee survives.
        """
        return self.camera_id.encode("utf-8")
