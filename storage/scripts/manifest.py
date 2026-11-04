"""The expected-event manifest shared by capture and reconciliation.

The manifest is a snapshot of the valid records that existed in a run topic
when the producer stopped.  It is deliberately independent of the worker
consumer group: replaying the topic with an audit consumer neither reads nor
changes the worker's committed offsets.

A stored-row count or ``count(DISTINCT event_id)`` cannot prove completeness.
The manifest provides the expected IDs, so reconciliation can name exactly
which Kafka-confirmed events are absent from PostgreSQL.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

MANIFEST_VERSION = 1

# Mirrors app/events/schema.py.  Fallbacks keep the manifest module importable
# when only the repository root is on PYTHONPATH; the capture/analysis commands
# normally run with PYTHONPATH=app:.
try:  # pragma: no cover - exercised indirectly by the normal app path
    from events.schema import EVENT_TYPES, SEVERITIES
except ImportError:  # pragma: no cover - fallback
    EVENT_TYPES = (
        "accident",
        "overspeeding",
        "no_helmet",
        "wrong_way",
        "illegal_stop",
    )
    SEVERITIES = ("low", "medium", "high", "critical")

# Matches worker.processing.is_critical: high and critical are the severities
# whose loss the durability experiment must report separately.
CRITICAL_SEVERITIES = ("high", "critical")


class ManifestError(ValueError):
    """The expected manifest is malformed or internally inconsistent."""


@dataclass(frozen=True)
class PartitionWatermark:
    """Low/high watermarks captured before the audit replay begins."""

    partition: int
    low: int
    high: int

    @property
    def record_count(self) -> int:
        return max(0, self.high - self.low)

    def to_dict(self) -> dict[str, int]:
        return {
            "partition": self.partition,
            "low": self.low,
            "high": self.high,
            "record_count": self.record_count,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "PartitionWatermark":
        try:
            partition = int(raw["partition"])
            low = int(raw["low"])
            high = int(raw["high"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ManifestError(f"invalid partition watermark: {raw!r}") from exc
        if partition < 0 or low < 0 or high < low:
            raise ManifestError(f"invalid partition watermark: {raw!r}")
        return cls(partition=partition, low=low, high=high)


@dataclass(frozen=True)
class ExpectedEvent:
    """One valid Kafka record that the workers should have stored."""

    event_id: str
    camera_id: str
    sequence: int
    event_type: str
    severity: str
    detected_at: str
    confidence: float
    partition: int
    offset: int

    @property
    def is_critical(self) -> bool:
        return self.severity in CRITICAL_SEVERITIES

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "camera_id": self.camera_id,
            "sequence": self.sequence,
            "event_type": self.event_type,
            "severity": self.severity,
            "detected_at": self.detected_at,
            "confidence": self.confidence,
            "partition": self.partition,
            "offset": self.offset,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ExpectedEvent":
        try:
            return cls(
                event_id=str(raw["event_id"]),
                camera_id=str(raw["camera_id"]),
                sequence=int(raw["sequence"]),
                event_type=str(raw["event_type"]),
                severity=str(raw["severity"]),
                detected_at=str(raw["detected_at"]),
                confidence=float(raw["confidence"]),
                partition=int(raw["partition"]),
                offset=int(raw["offset"]),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ManifestError(f"invalid expected event: {raw!r}") from exc


@dataclass(frozen=True)
class MalformedRecord:
    """A consumed Kafka record that could not be turned into an event.

    The worker skips such records too (and commits past them as poison
    pills), so they must not be counted as storage loss.  Keeping them in the
    manifest makes the omission explicit instead of silently invisible.
    """

    partition: int
    offset: int
    error: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "partition": self.partition,
            "offset": self.offset,
            "error": self.error,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "MalformedRecord":
        try:
            return cls(
                partition=int(raw["partition"]),
                offset=int(raw["offset"]),
                error=str(raw["error"]),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ManifestError(f"invalid malformed record: {raw!r}") from exc


@dataclass(frozen=True)
class ExpectedManifest:
    run_id: str
    topic: str
    captured_at: str
    bootstrap_servers: str
    partitions: tuple[PartitionWatermark, ...]
    events: tuple[ExpectedEvent, ...]
    malformed: tuple[MalformedRecord, ...] = ()
    duplicate_event_id_records: int = 0
    input_collisions: tuple[Mapping[str, Any], ...] = ()

    def expected_ids(self) -> frozenset[str]:
        return frozenset(event.event_id for event in self.events)

    def conflict_event_ids(self) -> frozenset[str]:
        ids: set[str] = set()
        for collision in self.input_collisions:
            for event_id in collision.get("event_ids", ()):
                ids.add(str(event_id))
        return frozenset(ids)

    def summary(self) -> dict[str, Any]:
        unique_ids = self.expected_ids()
        critical = [event for event in self.events if event.is_critical]
        return {
            "records_consumed": sum(p.record_count for p in self.partitions),
            "valid_records": len(self.events),
            "unique_event_ids": len(unique_ids),
            "duplicate_event_id_records": self.duplicate_event_id_records,
            "malformed_records": len(self.malformed),
            "input_collisions": len(self.input_collisions),
            "critical_events": len(critical),
            "critical_unique_event_ids": len(
                {event.event_id for event in critical}
            ),
            "partitions": [p.to_dict() for p in self.partitions],
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "manifest_version": MANIFEST_VERSION,
            "run_id": self.run_id,
            "topic": self.topic,
            "captured_at": self.captured_at,
            "bootstrap_servers": self.bootstrap_servers,
            "partitions": [p.to_dict() for p in self.partitions],
            "events": [event.to_dict() for event in self.events],
            "malformed": [record.to_dict() for record in self.malformed],
            "duplicate_event_id_records": self.duplicate_event_id_records,
            "input_collisions": [dict(collision) for collision in self.input_collisions],
            "summary": self.summary(),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ExpectedManifest":
        version = raw.get("manifest_version", MANIFEST_VERSION)
        if version != MANIFEST_VERSION:
            raise ManifestError(
                f"unsupported manifest_version {version!r}; expected {MANIFEST_VERSION}"
            )
        try:
            partitions = tuple(
                PartitionWatermark.from_dict(item)
                for item in raw.get("partitions", ())
            )
            events = tuple(
                ExpectedEvent.from_dict(item) for item in raw.get("events", ())
            )
            malformed = tuple(
                MalformedRecord.from_dict(item) for item in raw.get("malformed", ())
            )
            manifest = cls(
                run_id=str(raw["run_id"]),
                topic=str(raw["topic"]),
                captured_at=str(raw["captured_at"]),
                bootstrap_servers=str(raw.get("bootstrap_servers", "")),
                partitions=partitions,
                events=events,
                malformed=malformed,
                duplicate_event_id_records=int(
                    raw.get("duplicate_event_id_records", 0)
                ),
                input_collisions=tuple(
                    dict(item) for item in raw.get("input_collisions", ())
                ),
            )
        except (KeyError, TypeError, ValueError) as exc:
            if isinstance(exc, ManifestError):
                raise
            raise ManifestError(f"invalid expected manifest: {exc}") from exc
        _validate_manifest(manifest)
        return manifest


@dataclass(frozen=True)
class AuditRecord:
    """One record observed by the audit replay.

    ``payload`` is the decoded JSON object when parsing succeeded; ``error`` is
    set when the bytes were not a usable TrafficEvent.  Every consumed offset
    must appear in the builder, even when payload is None, so coverage can be
    checked against the captured watermarks.
    """

    partition: int
    offset: int
    payload: Mapping[str, Any] | None = None
    error: str | None = None


def _parse_event(
    record: AuditRecord,
) -> tuple[ExpectedEvent | None, MalformedRecord | None]:
    if record.error is not None or record.payload is None:
        return None, MalformedRecord(
            partition=record.partition,
            offset=record.offset,
            error=record.error or "record payload is missing",
        )

    payload = record.payload
    try:
        event_id = str(payload["event_id"])
        camera_id = str(payload["camera_id"])
        sequence = int(payload["sequence"])
        event_type = str(payload["event_type"])
        severity = str(payload["severity"])
        detected_at = str(payload["detected_at"])
        confidence = float(payload["confidence"])
    except (KeyError, TypeError, ValueError) as exc:
        return None, MalformedRecord(
            partition=record.partition,
            offset=record.offset,
            error=f"invalid event fields: {type(exc).__name__}: {exc}",
        )

    try:
        uuid.UUID(event_id)
    except (ValueError, AttributeError):
        return None, MalformedRecord(
            partition=record.partition,
            offset=record.offset,
            error="event_id is not a UUID",
        )

    if not camera_id:
        return None, MalformedRecord(
            partition=record.partition,
            offset=record.offset,
            error="camera_id is empty",
        )
    if event_type not in EVENT_TYPES:
        return None, MalformedRecord(
            partition=record.partition,
            offset=record.offset,
            error=f"unknown event_type: {event_type!r}",
        )
    if severity not in SEVERITIES:
        return None, MalformedRecord(
            partition=record.partition,
            offset=record.offset,
            error=f"unknown severity: {severity!r}",
        )
    if not 0.0 <= confidence <= 1.0:
        return None, MalformedRecord(
            partition=record.partition,
            offset=record.offset,
            error=f"confidence out of range: {confidence}",
        )
    try:
        datetime.fromisoformat(detected_at)
    except ValueError:
        return None, MalformedRecord(
            partition=record.partition,
            offset=record.offset,
            error=f"invalid detected_at: {detected_at!r}",
        )

    return (
        ExpectedEvent(
            event_id=event_id,
            camera_id=camera_id,
            sequence=sequence,
            event_type=event_type,
            severity=severity,
            detected_at=detected_at,
            confidence=confidence,
            partition=record.partition,
            offset=record.offset,
        ),
        None,
    )


def build_manifest(
    *,
    run_id: str,
    topic: str,
    captured_at: str,
    bootstrap_servers: str,
    watermarks: Sequence[PartitionWatermark],
    records: Iterable[AuditRecord],
) -> ExpectedManifest:
    """Build and validate an expected manifest from an audit replay.

    Coverage is checked per partition: every offset in ``[low, high)`` must
    have been observed exactly once.  A gap, duplicate offset, or missing tail
    raises ``ManifestError`` rather than producing a manifest that would
    understate the expected input.
    """

    if not run_id.strip():
        raise ManifestError("run_id must not be empty")
    if not topic.strip():
        raise ManifestError("topic must not be empty")

    ordered_watermarks = tuple(sorted(watermarks, key=lambda item: item.partition))
    partitions = [item.partition for item in ordered_watermarks]
    if len(partitions) != len(set(partitions)):
        raise ManifestError("duplicate partition watermark")

    expected_offsets = {
        wm.partition: set(range(wm.low, wm.high)) for wm in ordered_watermarks
    }
    observed_offsets: dict[int, set[int]] = {
        wm.partition: set() for wm in ordered_watermarks
    }

    events: list[ExpectedEvent] = []
    malformed: list[MalformedRecord] = []
    for record in records:
        if record.partition not in expected_offsets:
            raise ManifestError(
                f"record from unexpected partition {record.partition}"
            )
        seen = observed_offsets[record.partition]
        if record.offset in seen:
            raise ManifestError(
                f"duplicate record offset {record.partition}:{record.offset}"
            )
        if record.offset not in expected_offsets[record.partition]:
            raise ManifestError(
                f"record offset outside captured watermark "
                f"{record.partition}:{record.offset}"
            )
        seen.add(record.offset)

        event, bad = _parse_event(record)
        if event is not None:
            events.append(event)
        if bad is not None:
            malformed.append(bad)

    for wm in ordered_watermarks:
        missing = expected_offsets[wm.partition] - observed_offsets[wm.partition]
        if missing:
            sample = sorted(missing)[:5]
            raise ManifestError(
                f"incomplete capture for partition {wm.partition}: "
                f"{len(missing)} offset(s) missing (sample {sample})"
            )

    # Duplicate event IDs are legal Kafka records (for example a producer
    # retry) but represent one expected row.  Camera/sequence collisions with
    # different IDs are an input problem: the database can store only one of
    # them, so reconciliation must not call the other one storage loss.
    duplicate_event_id_records = len(events) - len({e.event_id for e in events})
    by_camera_sequence: dict[tuple[str, int], list[ExpectedEvent]] = {}
    for event in events:
        by_camera_sequence.setdefault((event.camera_id, event.sequence), []).append(
            event
        )

    collisions: list[dict[str, Any]] = []
    for (camera_id, sequence), group in sorted(by_camera_sequence.items()):
        ids = sorted({event.event_id for event in group})
        if len(ids) > 1:
            collisions.append(
                {
                    "camera_id": camera_id,
                    "sequence": sequence,
                    "event_ids": ids,
                    "record_count": len(group),
                }
            )

    manifest = ExpectedManifest(
        run_id=run_id.strip(),
        topic=topic.strip(),
        captured_at=captured_at,
        bootstrap_servers=bootstrap_servers,
        partitions=ordered_watermarks,
        events=tuple(
            sorted(
                events,
                key=lambda event: (
                    event.camera_id,
                    event.sequence,
                    event.event_id,
                    event.partition,
                    event.offset,
                ),
            )
        ),
        malformed=tuple(
            sorted(malformed, key=lambda item: (item.partition, item.offset))
        ),
        duplicate_event_id_records=duplicate_event_id_records,
        input_collisions=tuple(collisions),
    )
    _validate_manifest(manifest)
    return manifest


def _validate_manifest(manifest: ExpectedManifest) -> None:
    if not manifest.run_id:
        raise ManifestError("manifest has no run_id")
    if not manifest.topic:
        raise ManifestError("manifest has no topic")

    partitions = [item.partition for item in manifest.partitions]
    if len(partitions) != len(set(partitions)):
        raise ManifestError("manifest has duplicate partitions")

    for event in manifest.events:
        if event.partition not in partitions:
            raise ManifestError(
                f"event {event.event_id} has unknown partition {event.partition}"
            )
        try:
            uuid.UUID(event.event_id)
        except (ValueError, AttributeError) as exc:
            raise ManifestError(
                f"event {event.event_id!r} is not a UUID"
            ) from exc
        if not event.camera_id:
            raise ManifestError(f"event {event.event_id} has an empty camera_id")
        if event.event_type not in EVENT_TYPES:
            raise ManifestError(
                f"event {event.event_id} has unknown event_type {event.event_type!r}"
            )
        if event.severity not in SEVERITIES:
            raise ManifestError(
                f"event {event.event_id} has unknown severity {event.severity!r}"
            )


def save_manifest(manifest: ExpectedManifest, path: str | Path) -> Path:
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(
        json.dumps(manifest.to_dict(), indent=2, sort_keys=False) + "\n",
        encoding="utf-8",
    )
    return destination


def load_manifest(path: str | Path) -> ExpectedManifest:
    source = Path(path)
    try:
        raw = json.loads(source.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ManifestError(f"cannot read manifest {source}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise ManifestError(f"manifest {source} is not valid JSON: {exc}") from exc
    if not isinstance(raw, Mapping):
        raise ManifestError(f"manifest {source} is not a JSON object")
    return ExpectedManifest.from_dict(raw)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()
