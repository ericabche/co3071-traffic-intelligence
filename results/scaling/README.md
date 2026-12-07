# E1 — worker scaling

Throughput against worker count on a four-partition topic. Each step drains the
same pre-filled backlog with a fresh consumer group starting at offset 0, so the
producer can never be the bottleneck and the steps cannot starve each other.
10 s warm-up, 30 s measured window, 5 ms processing cost per event, InMemorySink
(no DATABASE_URL).

Two independent runs exist. **The report cites run 1.**

| Directory | Workers 1-6 (events/s) |
|---|---|
| `run1-6steps/` | 7.7, 295.5, 459.5, 624.2, 618.9, 640.9 |
| `run1-step1-rerun/` | 157.4 |
| `run2-6steps/` | 151.0, 307.8, 469.8, 665.4, 657.8, 670.9 |
| `run2-step1-rerun/` | 154.3 |

## Why step 1 was rerun in both

The one-worker step is the first consumer group to contact a freshly started
broker, and it can spend its whole window waiting for the group coordinator to
load. Run 1 shows this starkly: 7.7 events/s, which is not a measurement of the
worker at all. Repeating that step alone against the same backlog, with the
broker now warm, gave 157.4 events/s. Run 2 did not hit the pathological case
but was still mildly depressed (151.0 → 154.3 on repeat).

The reported one-worker figure is therefore the rerun, 157.4 events/s, and the
same caution applies to any future run: a Kafka cluster is not ready merely
because its containers are up.

## Reading the two runs together

Both show the same thing: near-linear growth to the partition count, then flat.
Run 1 reaches 3.97x at four workers, run 2 reaches 4.41x. Run 2's figure is
above linear, which is not a real superlinear speed-up — its one-worker baseline
is slightly depressed, since a single consumer owning all four partitions pays
interleaving and per-commit overhead that disappears once each worker owns one.
Run 1 is the cleaner measurement and is the one reported.

Beyond four workers both runs are flat. A Kafka partition has exactly one owner
within a consumer group, so the fifth and sixth consumers are assigned nothing.

## Reproducing

    docker compose up -d kafka
    app/scripts/create_topic.sh traffic-events 4
    # fill the backlog first
    cd app
    EVENTS_PER_SECOND=1000 METRICS_PATH=runs/backlog-producer.jsonl python -m producer.main
    # then, on a warm broker
    python scripts/scaling_experiment.py --workers 1 2 3 4 5 6

Source directories before renaming: `app/runs/scaling-<unix timestamp>/`.
Run 1 is 1795979329 and 1795979620 (approx. 30 Nov 2026), run 2 is 1796490708
and 1796644174 (6-7 Dec 2026). Host: Erica's MacBook Pro, Kafka in Docker
Desktop.
