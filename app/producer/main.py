"""Publishes synthetic traffic events to Kafka, keyed by camera_id.

Run:  python -m producer.main
"""

from __future__ import annotations

import signal
import sys

from confluent_kafka import Producer

import config
from events.generator import EventGenerator
from metrics.emit import MetricsEmitter

_running = True


def _stop(signum, frame):
    global _running
    _running = False


def build_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": config.BOOTSTRAP_SERVERS,
            "client.id": "traffic-generator",
            # acks=all: the broker confirms the write before we call it sent.
            # With a single broker this costs little; it matters once Person 1
            # runs a replicated cluster.
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
        }
    )


def main() -> int:
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    metrics = MetricsEmitter(
        source="producer",
        path=config.METRICS_PATH,
        interval_seconds=config.METRICS_INTERVAL_SECONDS,
    )
    producer = build_producer()
    generator = EventGenerator(
        camera_count=config.CAMERA_COUNT,
        events_per_second=config.EVENTS_PER_SECOND,
    )

    metrics.event(
        "producer_started",
        topic=config.TOPIC,
        target_events_per_second=config.EVENTS_PER_SECOND,
        camera_count=config.CAMERA_COUNT,
    )

    def on_delivery(err, msg):
        if err is not None:
            metrics.count("delivery_failed")
        else:
            metrics.count("delivered")

    try:
        for event in generator.stream():
            if not _running:
                break

            producer.produce(
                topic=config.TOPIC,
                key=event.key(),
                value=event.to_json(),
                on_delivery=on_delivery,
            )
            metrics.count("produced")

            # Serve delivery callbacks without blocking.
            producer.poll(0)
            # Compare produced_per_second against EVENTS_PER_SECOND: if it is
            # lower, the generator is the bottleneck and the scaling
            # experiment is measuring this process, not the workers.
            metrics.maybe_flush(target_events_per_second=config.EVENTS_PER_SECOND)
    finally:
        producer.flush(10)
        metrics.event("producer_stopped")
        metrics.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
