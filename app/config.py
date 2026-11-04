"""Experiment settings, read from the environment.

Every value an experiment varies lives here, so a run is configured by
environment variables rather than by editing code — and so the settings that
produced a result can be recorded alongside it.

Environment variables are used throughout because Docker, the shell and EC2
all speak them natively. .env.example lists the defaults, but this module does
not load .env itself: export the variables or source the file in your shell.
"""

import os


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def _float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


# --- Kafka ---------------------------------------------------------------

# The only setting that changes when the application moves from a local Docker
# broker to one running on EC2.
BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "localhost:9092")

TOPIC = os.getenv("TOPIC", "traffic-events")

# Workers sharing a group id split the partitions between them. Changing it
# mid-experiment starts a fresh group, which re-reads the topic from the start.
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "traffic-workers")

# Partition count caps useful parallelism: a fifth worker on four partitions
# sits idle. That plateau is the finding of the scaling experiment.
#
# Kafka can increase a topic's partition count but never decrease it, so
# testing fewer partitions requires a separate topic.
PARTITIONS = _int("PARTITIONS", 4)

# --- Generator -----------------------------------------------------------

# Events per second across all cameras. Must exceed what the workers can
# process, or an experiment measures the generator instead of the system.
EVENTS_PER_SECOND = _float("EVENTS_PER_SECOND", 200.0)

# More cameras spread events over more partition keys. Too few, and some
# partitions stay empty — which resembles a scaling failure but is not one.
CAMERA_COUNT = _int("CAMERA_COUNT", 50)

# --- Worker --------------------------------------------------------------

# Where the worker commits its offset, which decides what a crash costs:
#   at_most_once      commit before processing   -> events can be lost
#   at_least_once     commit after processing    -> events can be reprocessed
#   effectively_once  at_least_once + a sink that deduplicates on event_id
COMMIT_STRATEGY = os.getenv("COMMIT_STRATEGY", "at_least_once")

# Artificial per-event cost, in seconds. Without it a worker is effectively
# instant and the scaling curve measures Kafka rather than worker count.
# Calibrate so one worker clearly cannot keep up with EVENTS_PER_SECOND:
# 0.005 caps a single worker at roughly 200 events/s.
PROCESSING_COST_SECONDS = _float("PROCESSING_COST_SECONDS", 0.005)

# Unique per worker process. Stamped onto every event as processed_by, which
# is how stored rows show that another worker took over a partition.
WORKER_ID = os.getenv("WORKER_ID", "worker-1")

# --- Storage -------------------------------------------------------------

# Blank means InMemorySink. A configured but broken database must fail
# startup rather than fall back to memory.
DATABASE_URL = os.getenv("DATABASE_URL", "")

# --- Metrics -------------------------------------------------------------

# Destination for the JSON-lines metric stream. Empty means stdout; point it
# at one file per worker per run so the files can be merged afterwards.
METRICS_PATH = os.getenv("METRICS_PATH", "")

# How often counters are flushed as rates. This also sets the resolution of
# the recovery analysis, so lower it to 0.5 for the failure experiment.
METRICS_INTERVAL_SECONDS = _float("METRICS_INTERVAL_SECONDS", 2.0)


VALID_STRATEGIES = ("at_most_once", "at_least_once", "effectively_once")

# Fail at import rather than mid-run: a typo would otherwise fall through to
# at-least-once behaviour and silently invalidate the experiment.
if COMMIT_STRATEGY not in VALID_STRATEGIES:
    raise SystemExit(
        f"COMMIT_STRATEGY={COMMIT_STRATEGY!r} is not one of {VALID_STRATEGIES}"
    )
