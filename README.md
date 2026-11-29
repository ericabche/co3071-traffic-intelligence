# Traffic Intelligence — application layer (Person 2)

Event generator, Kafka producer and consumer workers for the CO3071 mini-project.
Runs entirely on a local Kafka in Docker; no AWS needed to develop against it.

## Run it

```bash
docker compose up -d kafka           # from the repo root; KRaft, arm64-native

cd app
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
./scripts/create_topic.sh traffic-events 4
```

Three terminals, all in `app/`:

```bash
WORKER_ID=worker-1 python -m worker.main     # terminal 1
WORKER_ID=worker-2 python -m worker.main     # terminal 2
python -m producer.main                      # terminal 3
```

A fourth terminal running `./scripts/watch_group.sh` shows partition ownership
live. Kill a worker with Ctrl-C and watch its partitions move — that is the
rebalance, and `rebalance_execution_seconds` in the metrics is how long it took.

## Layout

| Path | What it is |
| --- | --- |
| `app/config.py` | Everything the experiments vary, read from env |
| `app/events/schema.py` | The event contract — agree this with Person 3 first |
| `app/events/generator.py` | Synthetic detections, configurable rate |
| `app/producer/main.py` | Publishes keyed by `camera_id` |
| `app/worker/main.py` | Consumer loop; the commit strategy lives here |
| `app/worker/processing.py` | Validate, enrich, stamp — with a configurable cost |
| `app/worker/sink.py` | `InMemorySink`, or `PostgresSink` when `DATABASE_URL` is set |
| `app/metrics/emit.py` | JSON-lines metrics Person 3 reads into pandas |

## The three commit strategies

Set `COMMIT_STRATEGY` and rerun. This is the core of your part of the project.

| Strategy | Commit point | On a mid-event crash |
| --- | --- | --- |
| `at_most_once` | Before processing | Events are lost |
| `at_least_once` | After the sink write | Events are reprocessed |
| `effectively_once` | After the write, with dedup on `event_id` | No loss, no duplicate rows |

`effectively_once` here is at-least-once delivery plus an idempotent sink, not
Kafka transactions. Say which one you built — the distinction is a likely viva
question.

## Three things that will bite you

**The generator must outpace the workers.** Compare `produced_per_second` in
the producer's metrics against `EVENTS_PER_SECOND`. If it falls short, every
experiment is measuring this process rather than the system.

**Partition counts only go up.** Kafka cannot shrink a topic. For the
partition experiment, create `traffic-events-p1`, `-p2`, `-p4` as separate
topics.

**Processing cost is not decoration.** With `PROCESSING_COST_SECONDS=0` a
worker is effectively instant and the scaling curve goes flat regardless of
worker count.

## Scaling experiment (1 → 6 workers)

Fill a backlog first, so the producer cannot be the bottleneck, then drain it
with 1, 2, … 6 workers, each step a fresh consumer group from offset 0:

```bash
cd app && mkdir -p runs
# Let it run ~60 s (≈60 000 events), then Ctrl-C. Check in the file that
# produced_per_second actually reached the target.
EVENTS_PER_SECOND=1000 METRICS_PATH=runs/backlog-producer.jsonl python -m producer.main

python scripts/scaling_experiment.py --workers 1 2 3 4 5 6
```

Results land in `app/runs/scaling-<ts>/results.csv`. With 4 partitions the curve
rises to 4 workers and is flat after — a fifth worker gets no partition. With
the default `PROCESSING_COST_SECONDS=0.005` one worker manages roughly
200 events/s, so each 40-second step uses at most ~32 000 events; make the
backlog bigger if you raise `--seconds`. On one laptop, more than ~4 worker
processes may measure the laptop instead; run on EC2 Kafka (`infra/`) from
several machines if the curve looks wrong.

## Status

- Storage, reconciliation, crash trials and dashboard: done locally — see
  `docs/storage-replication.md`.
- RDS failover: waiting on the instance in `infra/README.md` (Tier 1). If it
  does not exist by 2 Dec, use the three-broker fallback documented there.
- Known limitation: a worker exits if PostgreSQL stays down past one
  reconnect (G3 in `docs/storage-replication.md`). Under at-least-once a
  restarted worker resumes from the last committed offset, so nothing is
  lost; it goes in the report as a limitation, not a fix.
