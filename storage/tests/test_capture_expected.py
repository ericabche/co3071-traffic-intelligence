from __future__ import annotations

import json
import uuid
from types import SimpleNamespace

import pytest

from storage.scripts.capture_expected import CaptureError, replay_topic


class FakeTopicPartition:
    def __init__(self, topic, partition, offset=None):
        self.topic = topic
        self.partition = partition
        self.offset = offset


class FakeMessage:
    def __init__(self, partition, offset, value):
        self._partition = partition
        self._offset = offset
        self._value = value

    def error(self):
        return None

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def value(self):
        return self._value


class FakeMetadata:
    def __init__(self, topic, partitions):
        self.topics = {
            topic: SimpleNamespace(
                error=None,
                partitions={partition: object() for partition in partitions},
            )
        }


class FakeConsumer:
    def __init__(self, topic, watermarks, messages):
        self.topic = topic
        self.watermarks = watermarks
        self.messages = list(messages)
        self.assigned = None

    def list_topics(self, topic, timeout):
        return FakeMetadata(self.topic, self.watermarks)

    def get_watermark_offsets(self, topic_partition, timeout, cached):
        return self.watermarks[topic_partition.partition]

    def assign(self, partitions):
        self.assigned = list(partitions)

    def poll(self, timeout):
        if not self.messages:
            return None
        return self.messages.pop(0)


def event_payload(camera="CAM-0001", sequence=1, event_id=None, severity="low"):
    return {
        "event_id": event_id or str(uuid.uuid4()),
        "camera_id": camera,
        "sequence": sequence,
        "event_type": "overspeeding",
        "severity": severity,
        "detected_at": "2026-01-01T00:00:00+00:00",
        "confidence": 0.9,
    }


def message(partition, offset, payload):
    return FakeMessage(partition, offset, json.dumps(payload).encode("utf-8"))


def test_replay_topic_bounds_to_captured_watermarks_and_records_malformed():
    watermarks = {0: (0, 2), 1: (0, 1)}
    messages = [
        message(0, 0, event_payload(sequence=1)),
        message(1, 0, event_payload(camera="CAM-0002", sequence=1)),
        FakeMessage(0, 1, b"not json"),
    ]
    consumer = FakeConsumer("run-topic", watermarks, messages)

    captured, records = replay_topic(
        consumer,
        "run-topic",
        timeout_seconds=1,
        poll_timeout=0.01,
        TopicPartition=FakeTopicPartition,
    )

    assert [wm.partition for wm in captured] == [0, 1]
    assert consumer.assigned[0].offset == 0
    assert len(records) == 3
    assert "not valid JSON" in records[2].error


def test_replay_topic_fails_on_expired_topic():
    consumer = FakeConsumer("run-topic", {0: (5, 7)}, [])
    with pytest.raises(CaptureError, match="expired records"):
        replay_topic(
            consumer,
            "run-topic",
            timeout_seconds=1,
            poll_timeout=0.01,
            TopicPartition=FakeTopicPartition,
        )


def test_replay_topic_fails_on_empty_topic():
    consumer = FakeConsumer("run-topic", {0: (0, 0)}, [])
    with pytest.raises(CaptureError, match="is empty"):
        replay_topic(
            consumer,
            "run-topic",
            timeout_seconds=1,
            poll_timeout=0.01,
            TopicPartition=FakeTopicPartition,
        )


def test_replay_topic_fails_on_incomplete_offset_range():
    consumer = FakeConsumer(
        "run-topic",
        {0: (0, 2)},
        [message(0, 0, event_payload())],
    )
    with pytest.raises(CaptureError, match="timed out"):
        replay_topic(
            consumer,
            "run-topic",
            timeout_seconds=0.1,
            poll_timeout=0.01,
            TopicPartition=FakeTopicPartition,
        )


def test_replay_topic_rejects_offset_gap():
    consumer = FakeConsumer(
        "run-topic",
        {0: (0, 2)},
        [message(0, 1, event_payload())],
    )
    with pytest.raises(CaptureError, match="expected offset 0"):
        replay_topic(
            consumer,
            "run-topic",
            timeout_seconds=1,
            poll_timeout=0.01,
            TopicPartition=FakeTopicPartition,
        )
