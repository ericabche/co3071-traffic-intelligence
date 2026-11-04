#!/usr/bin/env python3
"""Capture the expected event IDs from a finished run topic.

An independent audit consumer replays the topic after the producer has stopped.
It snapshots the partition high watermarks first, consumes only up to those
offsets, and writes a manifest of every valid event ID.  It uses direct
partition assignment and a throwaway group id, so it never joins the worker
group and never joins or changes the worker's committed offsets.

The topic must still contain the run from offset 0.  A non-zero low watermark
means retention removed records, and the manifest would understate the input;
that fails visibly instead of returning a plausible-looking manifest.

Usage:
    PYTHONPATH=app:. python -m storage.scripts.capture_expected \
        --topic p3-run-<run-id> --run-id <run-id> \
        --output runs/<run-id>/expected.json

Exit status is non-zero on an incomplete, expired, or unreadable capture.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from storage.scripts.manifest import (
    AuditRecord,
    ExpectedManifest,
    ManifestError,
    PartitionWatermark,
    build_manifest,
    save_manifest,
    utc_now,
)


class CaptureError(RuntimeError):
    """The audit replay could not produce a complete expected manifest."""


def _load_kafka():
    try:
        from confluent_kafka import Consumer, KafkaError, TopicPartition
    except ImportError as exc:  # pragma: no cover - environment dependent
        raise CaptureError(
            "capture_expected requires confluent-kafka; install "
            "app/requirements.txt and set PYTHONPATH=app:."
        ) from exc
    return Consumer, KafkaError, TopicPartition


def _topic_partitions(consumer: Any, topic: str, timeout: float) -> list[int]:
    try:
        metadata = consumer.list_topics(topic, timeout=timeout)
    except Exception as exc:  # confluent raises KafkaException
        raise CaptureError(
            f"cannot read topic metadata for {topic!r}: "
            f"{type(exc).__name__}: {exc}"
        ) from None

    topic_metadata = getattr(metadata, "topics", {}).get(topic)
    if topic_metadata is None:
        raise CaptureError(f"topic {topic!r} does not exist")
    if getattr(topic_metadata, "error", None) is not None:
        raise CaptureError(f"topic {topic!r} metadata error: {topic_metadata.error}")

    partitions = sorted(getattr(topic_metadata, "partitions", {}))
    if not partitions:
        raise CaptureError(f"topic {topic!r} has no partitions")
    return [int(partition) for partition in partitions]


def _watermarks(
    consumer: Any,
    topic: str,
    partitions: Sequence[int],
    timeout: float,
    TopicPartition: Any,
) -> tuple[PartitionWatermark, ...]:
    result: list[PartitionWatermark] = []
    for partition in partitions:
        try:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition), timeout=timeout, cached=False
            )
        except Exception as exc:
            raise CaptureError(
                f"cannot read watermarks for {topic}:{partition}: "
                f"{type(exc).__name__}: {exc}"
            ) from None
        if low < 0 or high < low:
            raise CaptureError(
                f"invalid watermarks for {topic}:{partition}: low={low} high={high}"
            )
        result.append(PartitionWatermark(int(partition), int(low), int(high)))
    return tuple(result)


def _decode_payload(raw: bytes | None) -> tuple[dict[str, Any] | None, str | None]:
    if raw is None:
        return None, "record has no value"
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        return None, f"record is not UTF-8: {exc}"
    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        return None, f"record is not valid JSON: {exc}"
    if not isinstance(payload, Mapping):
        return None, "record JSON is not an object"
    return dict(payload), None


def replay_topic(
    consumer: Any,
    topic: str,
    *,
    timeout_seconds: float = 60.0,
    poll_timeout: float = 0.5,
    TopicPartition: Any | None = None,
) -> tuple[tuple[PartitionWatermark, ...], list[AuditRecord]]:
    """Replay a topic from its captured low watermarks to its high watermarks.

    The consumer must already be configured with auto-commit disabled.  This
    function snapshots watermarks, directly assigns the partitions and stops
    at the snapshot ends, so concurrent producers cannot extend the manifest
    indefinitely.
    """

    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be > 0")
    if TopicPartition is None:
        _, _, TopicPartition = _load_kafka()

    partitions = _topic_partitions(consumer, topic, timeout_seconds)
    watermarks = _watermarks(
        consumer, topic, partitions, timeout_seconds, TopicPartition
    )

    expired = [wm for wm in watermarks if wm.low != 0]
    if expired:
        detail = ", ".join(
            f"partition {wm.partition} low={wm.low}" for wm in expired
        )
        raise CaptureError(
            "run topic has expired records ("
            + detail
            + "); use a fresh topic whose retention has not removed the run, "
            "then recreate/reproduce the run"
        )
    if all(wm.high == wm.low for wm in watermarks):
        raise CaptureError(
            f"topic {topic!r} is empty; produce events before capturing the "
            "expected manifest"
        )

    ends = {wm.partition: wm.high for wm in watermarks}
    next_offsets = {wm.partition: wm.low for wm in watermarks}
    assigned = [
        TopicPartition(topic, wm.partition, wm.low) for wm in watermarks
    ]
    consumer.assign(assigned)

    records: list[AuditRecord] = []
    deadline = time.monotonic() + timeout_seconds

    while any(next_offsets[p] < ends[p] for p in ends):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            progress = {
                p: f"{next_offsets[p]}/{ends[p]}" for p in sorted(ends)
            }
            raise CaptureError(
                f"capture timed out after {timeout_seconds:g}s; "
                f"partition progress {progress}"
            )

        message = consumer.poll(min(poll_timeout, max(0.05, remaining)))
        if message is None:
            # An idle poll is normal while waiting for a partition's tail.
            # Keep waiting until the bounded deadline rather than treating it
            # as failure.
            continue

        error = message.error()
        if error is not None:
            # Partition EOF is informational.  The offset loop, not EOF,
            # decides whether the captured range is complete.
            try:
                from confluent_kafka import KafkaError

                if error.code() == KafkaError._PARTITION_EOF:
                    continue
            except Exception:
                pass
            raise CaptureError(f"audit consumer error: {error}")

        partition = int(message.partition())
        offset = int(message.offset())
        if partition not in next_offsets:
            raise CaptureError(
                f"audit consumer received unexpected partition {partition}"
            )
        if offset < next_offsets[partition]:
            # Direct assignment starts at the low watermark; an earlier offset
            # can only be a broker-side redelivery, which is safe to ignore.
            continue
        if offset > next_offsets[partition]:
            raise CaptureError(
                f"incomplete replay for partition {partition}: expected offset "
                f"{next_offsets[partition]} but received {offset}"
            )
        if offset >= ends[partition]:
            # Already past the snapshot end; a concurrent producer may append,
            # but those records are outside this run snapshot.
            next_offsets[partition] = offset + 1
            continue

        payload, decode_error = _decode_payload(message.value())
        records.append(
            AuditRecord(
                partition=partition,
                offset=offset,
                payload=payload,
                error=decode_error,
            )
        )
        next_offsets[partition] = offset + 1

    return watermarks, records


def capture_topic_manifest(
    *,
    topic: str,
    run_id: str,
    bootstrap_servers: str,
    timeout_seconds: float = 60.0,
    client_id: str | None = None,
    group_id: str | None = None,
) -> ExpectedManifest:
    Consumer, _, TopicPartition = _load_kafka()
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id or f"storage-audit-{uuid.uuid4().hex}",
            "client.id": client_id or f"storage-audit-{run_id}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "auto.offset.reset": "earliest",
            "session.timeout.ms": 10000,
        }
    )
    try:
        watermarks, records = replay_topic(
            consumer,
            topic,
            timeout_seconds=timeout_seconds,
            TopicPartition=TopicPartition,
        )
    finally:
        consumer.close()

    try:
        manifest = build_manifest(
            run_id=run_id,
            topic=topic,
            captured_at=utc_now(),
            bootstrap_servers=bootstrap_servers,
            watermarks=watermarks,
            records=records,
        )
    except ManifestError as exc:
        raise CaptureError(str(exc)) from exc
    return manifest


def _default_run_id(topic: str) -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"audit-{topic}-{stamp}"


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topic", required=True, help="run topic to audit")
    parser.add_argument(
        "--run-id",
        default="",
        help="run identifier stored in the manifest (default: derived)",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument("--output", required=True, help="manifest JSON path")
    parser.add_argument(
        "--timeout-seconds",
        type=float,
        default=120.0,
        help="overall replay timeout (default: 120)",
    )
    parser.add_argument(
        "--group-id",
        default="",
        help="throwaway audit group id; never the worker group",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)

    run_id = args.run_id.strip() or _default_run_id(args.topic)
    try:
        manifest = capture_topic_manifest(
            topic=args.topic,
            run_id=run_id,
            bootstrap_servers=args.bootstrap_servers,
            timeout_seconds=args.timeout_seconds,
            group_id=args.group_id.strip() or None,
        )
    except (CaptureError, ManifestError) as exc:
        print(f"capture_expected: {exc}", file=sys.stderr)
        return 2

    destination = save_manifest(manifest, Path(args.output))
    print(json.dumps({"manifest": str(destination), **manifest.summary()}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
