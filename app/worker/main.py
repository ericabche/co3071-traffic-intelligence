"""Consumer worker. The commit strategy is the point of this file.

Run:  WORKER_ID=worker-1 python -m worker.main
      WORKER_ID=worker-2 python -m worker.main    (second terminal)

Then kill one and watch the other take its partitions. How you kill it
changes what you measure:

    Ctrl-C      the worker leaves the group politely (see the finally block),
                so Kafka rebalances within milliseconds. This measures
                rebalance cost, not failure detection.
    kill -9     the worker vanishes without saying anything. Kafka only
                notices when session.timeout.ms elapses with no heartbeat.
                This is the realistic crash, and the one to use in the report.

RECOVERY HAS TWO PARTS, and only one of them is visible from inside a single
worker:

    detection      Kafka waits out session.timeout.ms with no heartbeat before
                   declaring the worker dead. Measured in SECONDS, and it
                   dominates the total.
    rebalance      the actual reassignment once the death is known. Measured
                   in MILLISECONDS -- this is rebalance_execution_seconds below.

A surviving worker cannot see when the other one died, so detection cannot be
measured here. Instead every worker reports, per partition, when it last
processed something (partition_progress in each sample, in wall-clock epoch
seconds so it is comparable across processes). Merging the workers' metrics
files afterwards gives the real outage per partition:

    last progress on partition N by the dead worker
    -> first progress on partition N by whoever took over

scripts/analyze_recovery.py does that merge. Its resolution is
METRICS_INTERVAL_SECONDS, so set that to 0.5 during the failure experiment.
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

# Set to False by a signal; the loop then finishes the event it is holding and
# exits through the finally block. Exiting straight from the signal handler
# would abandon an uncommitted event and skip the clean group leave.
_running = True


def _stop(signum, frame):
    global _running
    _running = False


def build_consumer(metrics: MetricsEmitter, partition_progress: dict) -> Consumer:
    """Build the consumer and wire up the rebalance callbacks.

    partition_progress is passed in rather than owned here because the main
    loop writes to it and on_assign prunes it. Same dict, two writers.
    """
    consumer = Consumer(
        {
            "bootstrap.servers": config.BOOTSTRAP_SERVERS,
            # group.id is what makes these processes one consumer group: Kafka
            # splits the partitions between everyone sharing this id. Two
            # workers with DIFFERENT group ids would each get all partitions
            # and process every event twice.
            "group.id": config.CONSUMER_GROUP,
            # client.id only names this worker in logs and in the output of
            # kafka-consumer-groups.sh. It has no effect on assignment.
            "client.id": config.WORKER_ID,
            # Where a brand-new group starts reading. "earliest" replays the
            # whole topic, which is what you want when restarting an
            # experiment; "latest" would silently skip everything produced
            # before the worker came up.
            "auto.offset.reset": "earliest",
            # Manual commits -- the whole delivery-semantics question lives here.
            "enable.auto.commit": False,
            # Short timeouts so a killed worker is detected in seconds, not
            # tens of seconds. Raise if a loaded laptop triggers false
            # rebalances; note whatever you choose in the report, because it
            # is the detection-time / false-positive trade-off.
            "session.timeout.ms": 10000,
            # Heartbeats run on a background thread, so they keep arriving even
            # while this worker is busy processing. Rule of thumb: a third of
            # the session timeout, so two heartbeats can be lost before the
            # broker gives up on the worker.
            "heartbeat.interval.ms": 3000,
            # Unlike heartbeats, this one is about the MAIN loop: if poll() is
            # not called again within this window, Kafka assumes the worker is
            # stuck and revokes its partitions. Five minutes is generous on
            # purpose -- a high PROCESSING_COST_SECONDS must not be mistaken
            # for a crash.
            "max.poll.interval.ms": 300000,
        }
    )

    # A dict, not a plain variable: the callbacks below are nested functions,
    # and rebinding a name from inside one would need `nonlocal`. Mutating a
    # shared dict is the smaller trick.
    assign_state = {"last_revoke": None, "held": set()}

    def on_assign(_consumer, partitions):
        # None on the first assignment at startup -- nothing was revoked before
        # it, so there is no gap to report. A number here means this worker
        # went through a rebalance.
        gap = None
        if assign_state["last_revoke"] is not None:
            gap = round(time.perf_counter() - assign_state["last_revoke"], 3)

        assigned = {p.partition for p in partitions}
        # Partitions this worker did NOT hold before the rebalance. After a
        # crash these are the dead worker's partitions, and they are the ones
        # whose outage analyze_recovery.py measures. Without this split you
        # cannot tell "I took over two partitions" from "I kept what I had".
        gained = sorted(assigned - assign_state["held"])
        assign_state["held"] = assigned

        # Forget partitions this worker no longer owns. Without this it keeps
        # reporting a frozen timestamp for a partition someone else is now
        # handling, and analyze_recovery.py reads that stale entry as an
        # outage that never happened.
        for part in list(partition_progress):
            if part not in assigned:
                del partition_progress[part]

        metrics.event(
            "partitions_assigned",
            worker_id=config.WORKER_ID,
            partitions=sorted(assigned),
            gained_partitions=gained,
            # Seconds between this worker's revoke and its new assignment --
            # the rebalance protocol only. NOT the recovery time: detecting
            # the crash took session.timeout.ms before any of this started.
            rebalance_execution_seconds=gap,
        )

    def on_revoke(_consumer, partitions):
        # Kafka revokes partitions from EVERY member before reassigning them,
        # so a surviving worker sees this too, not just the one leaving. That
        # brief stop-the-world is the cost of a rebalance.
        assign_state["last_revoke"] = time.perf_counter()
        metrics.event(
            "partitions_revoked",
            worker_id=config.WORKER_ID,
            partitions=[p.partition for p in partitions],
        )

    consumer.subscribe([config.TOPIC], on_assign=on_assign, on_revoke=on_revoke)
    return consumer


def main() -> int:
    # SIGINT is Ctrl-C, SIGTERM is `docker stop` and `kill` without -9.
    # SIGKILL (kill -9) cannot be caught -- that is the point of using it to
    # simulate a crash.
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    metrics = MetricsEmitter(
        source=config.WORKER_ID,
        path=config.METRICS_PATH,
        interval_seconds=config.METRICS_INTERVAL_SECONDS,
    )
    sink = InMemorySink()

    # Per-partition progress, reported in every sample. The timestamps are
    # time.time(), not perf_counter(): perf_counter is only meaningful inside
    # one process, and the whole point of this record is to be compared with
    # ANOTHER worker's metrics file after a crash.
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
            # The timeout matters: poll() returns None when nothing arrives,
            # which lets the loop notice _running going False and lets metrics
            # flush on schedule even on an idle topic.
            msg = consumer.poll(timeout=1.0)
            metrics.maybe_flush(
                worker_id=config.WORKER_ID,
                commit_strategy=strategy,
                # json.dumps turns the int keys into strings, which is what
                # analyze_recovery.py expects to read back.
                partition_progress=partition_progress,
            )

            if msg is None:
                continue
            if msg.error():
                # _PARTITION_EOF just means "caught up with this partition".
                # It is informational, not a failure.
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())

            # ---------------------------------------------------------------
            # AT-MOST-ONCE: commit first. If this process dies between the
            # commit and the sink write, that event is gone -- nobody will
            # re-deliver it. Cheapest, and loses data.
            # ---------------------------------------------------------------
            if strategy == "at_most_once":
                consumer.commit(message=msg, asynchronous=False)

            try:
                event = TrafficEvent.from_json(msg.value())
            except (ValueError, TypeError):
                # Commit anyway. An un-committable bad message would be
                # re-delivered forever and block its whole partition -- the
                # classic poison-pill stall. Counting it keeps it visible.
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
                # Same reasoning as above: a structurally valid message with
                # nonsense in it is skipped, not retried forever.
                metrics.count("invalid")
                if strategy != "at_most_once":
                    consumer.commit(message=msg, asynchronous=False)
                continue

            # ---------------------------------------------------------------
            # EFFECTIVELY-ONCE: the sink deduplicates on event_id, so a
            # reprocessed event after a crash lands once. Delivery is still
            # at-least-once; the *effect* is exactly-once. (True Kafka EOS
            # would need transactions -- say which one you built.)
            # ---------------------------------------------------------------
            was_new = sink.write(event)
            if not was_new:
                # Every suppressed duplicate is one event that WOULD have been
                # written twice under plain at-least-once. This counter is the
                # headline number of the failure-recovery experiment.
                metrics.count("duplicates_suppressed")

            metrics.count("processed")
            if is_critical(event):
                metrics.count("critical")

            # Record progress on this partition. Written after the sink write,
            # so it means "handled", not "received". The next sample carries it
            # to the metrics file, which is how the outage becomes visible once
            # the workers' files are merged.
            partition_progress[msg.partition()] = {
                "last_processed_epoch": round(time.time(), 3),
                "last_offset": msg.offset(),
            }

            # ---------------------------------------------------------------
            # AT-LEAST-ONCE: commit after the write. Crash before this line
            # and the event is re-delivered to whoever takes the partition --
            # that is the duplicate count in experiment 2.
            #
            # asynchronous=False waits for the broker to acknowledge the
            # offset. It is slower per event, but an async commit could still
            # be in flight when the process dies, which would blur exactly the
            # boundary this experiment measures.
            # ---------------------------------------------------------------
            if strategy != "at_most_once":
                consumer.commit(message=msg, asynchronous=False)

    finally:
        metrics.event(
            "worker_stopped",
            worker_id=config.WORKER_ID,
            written=sink.written,
            duplicates=sink.duplicates,
        )
        # close() tells the group this worker is leaving, so the others
        # rebalance immediately instead of waiting out session.timeout.ms.
        # That is why Ctrl-C recovers so much faster than kill -9.
        consumer.close()
        sink.close()
        metrics.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())