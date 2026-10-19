"""The consumer worker. Where it commits its offset is the point of the file.

Run:  WORKER_ID=worker-1 python -m worker.main
      WORKER_ID=worker-2 python -m worker.main    (second terminal)

How a worker is stopped changes what the run measures:

    Ctrl-C    leaves the group cleanly, so the others rebalance within
              milliseconds. This measures rebalance cost, not failure
              detection.
    kill -9   cannot be caught, so Kafka only notices when the heartbeats
              stop arriving for session.timeout.ms. This is the realistic
              crash and the one the experiment uses.

Recovery has two parts, and a single worker can only see one of them. The
rebalance takes milliseconds and is reported here as
rebalance_execution_seconds. Detection takes seconds, and a surviving worker
cannot observe it, because it has no way to know when the other worker died.

Detection is recovered afterwards instead: every worker reports, per
partition, when it last processed something, in wall-clock time so the
figures are comparable across processes. Merging the workers' metric files
gives the real outage — scripts/analyze_recovery.py does that, at a
resolution of METRICS_INTERVAL_SECONDS.
"""

from __future__ import annotations

import signal
import sys
import time

from confluent_kafka import Consumer, KafkaError, KafkaException

import config
from events.schema import TrafficEvent
from metrics.emit import MetricsEmitter
from worker.processing import ValidationError, is_critical, process
from worker.sink import InMemorySink

# Cleared by a signal. The loop then finishes the event it is holding and
# exits through the finally block; returning straight from the handler would
# abandon an uncommitted event and skip the clean group leave.
_running = True


def _stop(signum, frame):
    global _running
    _running = False


def build_consumer(metrics: MetricsEmitter, partition_progress: dict) -> Consumer:
    """Build the consumer and wire up its rebalance callbacks.

    partition_progress is passed in rather than owned here because the main
    loop writes to it and the assignment callback prunes it.
    """
    consumer = Consumer(
        {
            "bootstrap.servers": config.BOOTSTRAP_SERVERS,
            # The group id is what makes these processes one consumer group:
            # Kafka divides the partitions among everyone sharing it. Two
            # workers with different group ids would each receive every
            # partition and process every event twice.
            "group.id": config.CONSUMER_GROUP,
            # Names this worker in logs and in kafka-consumer-groups.sh
            # output. Has no effect on which partitions it is given.
            "client.id": config.WORKER_ID,
            # Where a new group starts reading. "earliest" replays the topic
            # from the beginning, which is what a repeated experiment wants;
            # "latest" would silently skip everything produced beforehand.
            "auto.offset.reset": "earliest",
            # Offsets are committed by hand below. The delivery-semantics
            # question lives entirely in where that happens.
            "enable.auto.commit": False,
            # How long the broker waits without a heartbeat before declaring
            # this worker dead. Lower values detect a crash sooner but make a
            # briefly overloaded worker look dead, triggering a rebalance
            # nobody needed. Whatever is chosen here is the dominant term in
            # the measured recovery time.
            "session.timeout.ms": 10000,
            # Heartbeats run on a background thread, so they continue while
            # this worker is busy processing. A third of the session timeout
            # lets two heartbeats be lost before the broker gives up.
            "heartbeat.interval.ms": 3000,
            # This one concerns the main loop rather than the heartbeat
            # thread: if poll is not called again within the window, Kafka
            # treats the worker as stuck. Generous on purpose, so a high
            # PROCESSING_COST_SECONDS is not mistaken for a hang.
            "max.poll.interval.ms": 300000,
        }
    )

    # A dict rather than plain variables: the callbacks below are nested
    # functions, and rebinding a name inside one would need `nonlocal`.
    assign_state = {"last_revoke": None, "held": set()}

    def on_assign(_consumer, partitions):
        # None on the first assignment at startup, since nothing was revoked
        # beforehand. A value here means this worker went through a rebalance.
        gap = None
        if assign_state["last_revoke"] is not None:
            gap = round(time.perf_counter() - assign_state["last_revoke"], 3)

        assigned = {p.partition for p in partitions}

        # Partitions this worker did not hold before. After a crash these are
        # the dead worker's, and they are the ones whose outage the recovery
        # analysis measures. Without the distinction, taking over two
        # partitions is indistinguishable from keeping the two already held.
        gained = sorted(assigned - assign_state["held"])
        assign_state["held"] = assigned

        # Forget partitions this worker no longer owns. Keeping them would
        # mean reporting a frozen timestamp for a partition another worker is
        # now handling, which the recovery analysis would read as an outage.
        for part in list(partition_progress):
            if part not in assigned:
                del partition_progress[part]

        metrics.event(
            "partitions_assigned",
            worker_id=config.WORKER_ID,
            partitions=sorted(assigned),
            gained_partitions=gained,
            # The rebalance protocol only. Not the recovery time: detecting
            # the crash took session.timeout.ms before any of this began.
            rebalance_execution_seconds=gap,
        )

    def on_revoke(_consumer, partitions):
        # Kafka revokes partitions from every member before reassigning them,
        # so a surviving worker sees this too. That brief pause is the cost of
        # a rebalance, and it applies to the whole group.
        assign_state["last_revoke"] = time.perf_counter()
        metrics.event(
            "partitions_revoked",
            worker_id=config.WORKER_ID,
            partitions=[p.partition for p in partitions],
        )

    consumer.subscribe([config.TOPIC], on_assign=on_assign, on_revoke=on_revoke)
    return consumer


def main() -> int:
    # SIGINT is Ctrl-C and SIGTERM is an ordinary kill. SIGKILL cannot be
    # caught, which is exactly why kill -9 is used to simulate a crash.
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    metrics = MetricsEmitter(
        source=config.WORKER_ID,
        path=config.METRICS_PATH,
        interval_seconds=config.METRICS_INTERVAL_SECONDS,
    )
    sink = InMemorySink()

    # When this worker last processed something, per partition. The timestamps
    # are wall-clock rather than perf_counter, which is only meaningful inside
    # one process — the whole purpose of this record is to be compared with
    # another worker's file after a crash.
    #
    # Created before the consumer because the rebalance callbacks prune it.
    partition_progress: dict[int, dict] = {}
    consumer = build_consumer(metrics, partition_progress)

    strategy = config.COMMIT_STRATEGY

    # Recorded at startup so a metrics file can be read back without having to
    # remember which settings produced it.
    metrics.event(
        "worker_started",
        worker_id=config.WORKER_ID,
        commit_strategy=strategy,
        processing_cost_seconds=config.PROCESSING_COST_SECONDS,
    )

    try:
        while _running:
            # The timeout matters: poll returns None when nothing arrives,
            # which lets the loop notice _running going false and lets metrics
            # flush on schedule even while the topic is idle.
            msg = consumer.poll(timeout=1.0)
            metrics.maybe_flush(
                worker_id=config.WORKER_ID,
                commit_strategy=strategy,
                # json.dumps renders the int keys as strings, which is the
                # form the recovery analysis reads back.
                partition_progress=partition_progress,
            )

            if msg is None:
                continue
            if msg.error():
                # Partition EOF means this worker has caught up with the end
                # of a partition. Informational, not a failure.
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())

            # AT-MOST-ONCE commits before the work is done. If the process
            # dies between this line and the sink write, that event is gone:
            # the offset says it was handled and nobody will re-deliver it.
            if strategy == "at_most_once":
                consumer.commit(message=msg, asynchronous=False)

            try:
                event = TrafficEvent.from_json(msg.value())
            except (ValueError, TypeError):
                # Committed regardless. An un-committable bad message would be
                # re-delivered forever and block its whole partition — the
                # classic poison-pill stall. The counter keeps it visible.
                metrics.count("malformed")
                if strategy != "at_most_once":
                    consumer.commit(message=msg, asynchronous=False)
                continue

            try:
                event = process(
                    event,
                    worker_id=config.WORKER_ID,
                    cost_seconds=config.PROCESSING_COST_SECONDS,
                )
            except ValidationError:
                # Same reasoning: a structurally valid message with nonsense
                # in it is skipped rather than retried forever.
                metrics.count("invalid")
                if strategy != "at_most_once":
                    consumer.commit(message=msg, asynchronous=False)
                continue

            # Under EFFECTIVELY-ONCE the sink deduplicates on event_id, so an
            # event reprocessed after a crash is stored once. Delivery is
            # still at-least-once; only the effect is exactly-once. True
            # Kafka exactly-once semantics would require transactions.
            was_new = sink.write(event)
            if not was_new:
                # Each suppressed duplicate is one event that plain
                # at-least-once would have written twice. This counter is the
                # headline number of the failure-recovery experiment.
                metrics.count("duplicates_suppressed")

            metrics.count("processed")
            if is_critical(event):
                metrics.count("critical")

            # Recorded after the write, so it means handled rather than
            # received. The next sample carries it to the metrics file, which
            # is how an outage becomes visible once the files are merged.
            partition_progress[msg.partition()] = {
                "last_processed_epoch": round(time.time(), 3),
                "last_offset": msg.offset(),
            }

            # AT-LEAST-ONCE commits after the write. A crash before this line
            # means the event is re-delivered to whoever takes the partition,
            # which is the duplicate count the experiment measures.
            #
            # The commit is synchronous: slower per event, but an async commit
            # could still be in flight when the process dies, blurring the
            # exact boundary being measured.
            if strategy != "at_most_once":
                consumer.commit(message=msg, asynchronous=False)

    finally:
        metrics.event(
            "worker_stopped",
            worker_id=config.WORKER_ID,
            written=sink.written,
            duplicates=sink.duplicates,
        )
        # Tells the group this worker is leaving, so the others rebalance
        # immediately instead of waiting out session.timeout.ms. This is why
        # Ctrl-C recovers so much faster than kill -9, and why the absence of
        # a worker_stopped record marks a run as a real crash.
        consumer.close()
        sink.close()
        metrics.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
