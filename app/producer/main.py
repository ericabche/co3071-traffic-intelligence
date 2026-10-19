"""Publishes synthetic traffic events to Kafka, keyed by camera_id.

Run:  python -m producer.main

Emits its own rate alongside the configured target. When the rate falls short
of the target this process is the bottleneck, and any experiment running at
the same time measured the generator rather than the system.
"""

from __future__ import annotations

import signal
import sys

from confluent_kafka import Producer

import config
from events.generator import EventGenerator
from metrics.emit import MetricsEmitter

# Cleared by a signal so the loop can finish its current event and flush
# buffered messages through the finally block.
_running = True


def _stop(signum, frame):
    global _running
    _running = False


def build_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": config.BOOTSTRAP_SERVERS,
            "client.id": "traffic-generator",
            # The broker confirms a write before it counts as delivered.
            # Costs little against a single broker; matters once the cluster
            # is replicated.
            "acks": "all",
            # Retries cannot produce duplicate records on the broker side.
            "enable.idempotence": True,
            # Batch window. Trades a few milliseconds of latency for fewer,
            # larger requests.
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

    # Recorded at startup so a metrics file can be read back without having to
    # remember which settings produced it.
    metrics.event(
        "producer_started",
        topic=config.TOPIC,
        target_events_per_second=config.EVENTS_PER_SECOND,
        camera_count=config.CAMERA_COUNT,
    )

    def on_delivery(err, msg):
        """Called once the broker acknowledges a message, or fails to.

        Delivery is asynchronous, so a gap between produced and delivered
        means messages are still in flight or being retried.
        """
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

            # Serves pending delivery callbacks without blocking.
            producer.poll(0)

            metrics.maybe_flush(target_events_per_second=config.EVENTS_PER_SECOND)
    finally:
        # Waits for in-flight messages so the delivered count is final.
        producer.flush(10)
        metrics.event("producer_stopped")
        metrics.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
