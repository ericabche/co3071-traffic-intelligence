"""Central configuration, read from environment variables.

Everything the experiments need to vary lives here, so Person 3 can change
load, worker count and commit strategy between runs without editing code --
and so a run's settings can be recorded alongside its results.

Nothing here is read from a file: environment variables are what Docker, the
shell and later Person 1's EC2 instances all speak natively. Copy .env.example
to .env for your own defaults.
"""

import os


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def _float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


# --- Kafka ---------------------------------------------------------------
# localhost while Kafka runs in Docker on your laptop. Person 1 replaces this
# with the broker's address on EC2 -- it is the only line that has to change
# when the application moves to AWS.
BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("TOPIC", "traffic-events")

# Every worker sharing this group id splits the partitions between them.
# Changing it mid-experiment starts a fresh group that re-reads the topic from
# the beginning, which is occasionally useful and otherwise confusing.
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "traffic-workers")

# Partition count caps useful parallelism: a seventh worker on four partitions
# sits idle. That plateau is the finding in the scaling experiment.
#
# Kafka cannot DECREASE a topic's partition count. For the partition-count
# experiment, create separate topics (traffic-events-p1, -p2, -p4) and point
# TOPIC at each in turn.
PARTITIONS = _int("PARTITIONS", 4)

# --- Generator -----------------------------------------------------------
# Events per second across all cameras. Must exceed what the workers can
# process, or every experiment measures the generator instead of the system.
# Check the producer's own produced_per_second against this before trusting a
# result: if it falls short, this process is the bottleneck.
EVENTS_PER_SECOND = _float("EVENTS_PER_SECOND", 200.0)

# More cameras spread events over more partition keys. Too few and some
# partitions stay empty, which looks like a scaling failure but is not.
CAMERA_COUNT = _int("CAMERA_COUNT", 50)

# --- Worker --------------------------------------------------------------
# "at_most_once"      commit before processing  -> events can be lost
# "at_least_once"     commit after processing   -> events can be reprocessed
# "effectively_once"  at-least-once + idempotent sink keyed on event_id
COMMIT_STRATEGY = os.getenv("COMMIT_STRATEGY", "at_least_once")

# Artificial per-event processing cost in seconds. Without this a worker is
# effectively instant, the scaling curve goes flat and measures Kafka, not you.
#
# Calibrate it: pick a value where one worker clearly cannot keep up with
# EVENTS_PER_SECOND, so that adding workers visibly helps. 0.005 means one
# worker handles at most ~200 events/s.
PROCESSING_COST_SECONDS = _float("PROCESSING_COST_SECONDS", 0.005)

# Must be unique per worker process -- it is stamped onto every processed event
# as processed_by, which is how the stored rows show that a different worker
# took over a partition after a crash.
WORKER_ID = os.getenv("WORKER_ID", "worker-1")

# --- Metrics -------------------------------------------------------------
# One JSON object per line. Empty means stdout, which is fine while developing.
# Point it at a file per run (runs/scaling-4workers.jsonl) so Person 3 can read
# the runs straight into pandas.
METRICS_PATH = os.getenv("METRICS_PATH", "")

# How often counters are flushed as rates. Shorter gives a finer-grained curve
# around a crash; longer is less noisy.
METRICS_INTERVAL_SECONDS = _float("METRICS_INTERVAL_SECONDS", 2.0)

VALID_STRATEGIES = ("at_most_once", "at_least_once", "effectively_once")

# Fail at import rather than part-way through a run: a typo in COMMIT_STRATEGY
# would otherwise silently fall through to at-least-once behaviour and quietly
# invalidate the experiment.
if COMMIT_STRATEGY not in VALID_STRATEGIES:
    raise SystemExit(
        f"COMMIT_STRATEGY={COMMIT_STRATEGY!r} is not one of {VALID_STRATEGIES}"
    )