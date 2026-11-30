# Application layer (Person 2)

Event generator, Kafka producer and consumer workers. Runs against the local
Kafka from the root `docker-compose.yml`; no AWS needed. All commands below
are run from `app/` with the virtual environment active.

## Layout

| Path | What it is |
| --- | --- |
| `config.py` | Everything the experiments vary, read from env |
| `events/schema.py` | The event contract shared with storage |
| `events/generator.py` | Synthetic detections, configurable rate |
| `producer/main.py` | Publishes keyed by `camera_id`, `acks=all`, idempotent |
| `worker/main.py` | Consumer loop; the commit strategy lives here |
| `worker/processing.py` | Validate, enrich, stamp — with a configurable cost |
| `worker/sink.py` | `InMemorySink`, or `PostgresSink` when `DATABASE_URL` is set |
| `metrics/emit.py` | JSON-lines metrics used by every experiment |
| `scripts/` | Topic creation, group watcher, recovery analysis, scaling run |

## Commit strategies

Set `COMMIT_STRATEGY` and rerun.

| Strategy | Commit point | On a mid-event crash |
| --- | --- | --- |
| `at_most_once` | Before processing | Events can be lost |
| `at_least_once` | After the sink write | Events can be reprocessed |
| `effectively_once` | After the write, with dedup on `event_id` | No loss, no duplicate rows |

`effectively_once` is at-least-once delivery plus an idempotent sink, not
Kafka transactions.

## Watching a rebalance

Run two workers and the producer (see the root README), plus
`./scripts/watch_group.sh` in a fourth terminal. Stop a worker and watch its
partitions move; `rebalance_execution_seconds` in the metrics is how long it
took.

## Scaling experiment (1 → 6 workers)

Fill a backlog first, so the producer cannot be the bottleneck, then drain it
with 1, 2, … 6 workers, each step a fresh consumer group from offset 0:

```bash
mkdir -p runs
# Let it run ~60 s (≈60 000 events), then Ctrl-C. Check in the file that
# produced_per_second actually reached the target.
EVENTS_PER_SECOND=1000 METRICS_PATH=runs/backlog-producer.jsonl python -m producer.main

python scripts/scaling_experiment.py --workers 1 2 3 4 5 6
```

Results land in `runs/scaling-<ts>/results.csv`; the recorded run is in
`results/scaling/`. Each 40-second step uses at most ~32 000 events; make the
backlog bigger if you raise `--seconds`.

On a freshly started broker the first consumer group can spend its whole
warm-up waiting for the group coordinator. If step 1 looks far too low, rerun
it alone with `--workers 1`.

## Pitfalls

- **The generator must outpace the workers.** Compare `produced_per_second`
  with `EVENTS_PER_SECOND`; if it falls short, the experiment measures the
  generator.
- **Partition counts only go up.** Use one topic per partition count
  (`traffic-events-p1`, `-p2`, `-p4`).
- **Processing cost matters.** With `PROCESSING_COST_SECONDS=0` workers are
  effectively instant and the scaling curve measures Kafka instead.
