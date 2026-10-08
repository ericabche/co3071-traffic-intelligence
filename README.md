# Traffic Intelligence — application layer (Person 2)

Event generator, Kafka producer and consumer workers for the CO3071 mini-project.
Runs entirely on a local Kafka in Docker; no AWS needed to develop against it.

## Run it

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

docker compose up -d                 # Kafka in KRaft mode, arm64-native
./scripts/create_topic.sh traffic-events 4
```

Three terminals:

```bash
WORKER_ID=worker-1 python -m worker.main     # terminal 1
WORKER_ID=worker-2 python -m worker.main     # terminal 2
python -m producer.main                      # terminal 3
```

A fourth terminal running `./scripts/watch_group.sh` shows partition ownership
live. Kill a worker with Ctrl-C and watch its partitions move — that is the
rebalance, and `rebalance_gap_seconds` in the metrics is how long it took.

## Layout

| Path | What it is |
| --- | --- |
| `config.py` | Everything the experiments vary, read from env |
| `events/schema.py` | The event contract — agree this with Person 3 first |
| `events/generator.py` | Synthetic detections, configurable rate |
| `producer/main.py` | Publishes keyed by `camera_id` |
| `worker/main.py` | Consumer loop; the commit strategy lives here |
| `worker/processing.py` | Validate, enrich, stamp — with a configurable cost |
| `worker/sink.py` | Seam to Person 3's storage; `InMemorySink` until RDS lands |
| `metrics/emit.py` | JSON-lines metrics Person 3 reads into pandas |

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

## Not yet done

- `PostgresSink` is Person 3's to implement (`worker/sink.py` says what the
  table needs).
- No tests. Add one that round-trips an event through `to_json`/`from_json`
  before the schema is shared with Person 3.
- Nothing is deployed; Person 1's Terraform supplies `BOOTSTRAP_SERVERS` later.
