"""The event contract between the generator, the workers and storage.

Agree this with Person 3 before anyone writes code against it. Changing it
later means changing the producer, the worker and the database schema at once.

Field requirements for the storage layer:
    Always present (NOT NULL):  event_id, camera_id, sequence, event_type,
                                severity, detected_at, confidence
    May be empty:               location (an empty dict if the camera has no
                                fixed coordinates)
    NULL until a worker handles the event:
                                processed_at, processed_by

    event_id carries the UNIQUE constraint. (camera_id, sequence) is unique too
    and is what gap detection checks, but only event_id is used for dedup.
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

# Ordered from least to most serious -- processing.py relies on this order
# to decide which events are critical.
SEVERITIES = ("low", "medium", "high", "critical")


@dataclass
class TrafficEvent:
    """One synthetic detection from the (black-box) AI on one camera.

    event_id and sequence are assigned at generation time, NOT derived from a
    timestamp. Wall clocks across nodes are unreliable, so a timestamp-derived
    id would not match on a reprocessed event -- which is exactly when you need
    it to. With these two fields, deduplication at the sink is a unique
    constraint on event_id, and gap detection is a check on sequence.
    """

    event_id: str
    camera_id: str
    sequence: int
    event_type: str
    severity: str
    detected_at: str
    confidence: float
    location: dict = field(default_factory=dict)

    # --- added by the worker, not the generator ---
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

        Keying on camera_id puts every event from one camera on one partition,
        which is what gives you per-camera ordering. Without a key Kafka spreads
        messages round-robin and there is no ordering guarantee left to show.
        """
        return self.camera_id.encode("utf-8")