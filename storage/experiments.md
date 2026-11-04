# Storage and replication experiments — runbook

This runbook reproduces the local storage evidence for Person 3. It covers
expected-event capture, PostgreSQL reconciliation, isolated crash trials, a
local PostgreSQL restart rehearsal, the storage probe, and the 300,000-row
dashboard benchmark.

Everything here is local. AWS/RDS work remains blocked on G2 and sustained
worker recovery remains blocked on G3; neither is simulated as a success.

## 1. Prerequisites

From the repository root:

```bash
python3 -m venv app/.venv
source app/.venv/bin/activate
python -m pip install -r app/requirements.txt -r app/requirements-dev.txt
python -m pip install -r dashboard/requirements.txt
docker compose up -d postgres kafka
docker compose ps
```

Use `PYTHONPATH=app:.` for every storage script and test invocation. On this
host, Python 3.13 had no `cp313` wheel for `confluent-kafka==2.5.3`, so the
Kafka worker/producer processes also needed:

```bash
export LD_LIBRARY_PATH=/usr/local/lib
```

That is a host-environment detail, not a repository requirement.

Create disposable databases once and apply the schema. Do **not** point these
commands at a shared or production database.

```bash
export PGPASSWORD=traffic
psql -h localhost -U postgres -d postgres -c "CREATE DATABASE traffic_test_p3_prompt4"
psql -h localhost -U postgres -d postgres -c "CREATE DATABASE traffic_perf_p3_prompt4"
psql -h localhost -U postgres -d postgres -c "CREATE DATABASE traffic_probe_p3_prompt4"

for db in traffic_test_p3_prompt4 traffic_perf_p3_prompt4 traffic_probe_p3_prompt4; do
  psql "postgresql://postgres:traffic@localhost:5432/$db" \
    -v ON_ERROR_STOP=1 -f storage/schema.sql
done
```

`storage/schema.sql` is repeatable bootstrap, not migration. The worker never
creates or migrates tables.

## 2. Run isolation rules

Each trial must have all four of these unique:

1. Kafka topic (four partitions),
2. Kafka consumer group,
3. disposable PostgreSQL database, and
4. run directory / metrics paths.

A new Kafka group alone does **not** isolate a run: `EventGenerator` restarts
each camera's sequence at 1, so a second producer against the same database can
collide on `UNIQUE (camera_id, sequence)`. Use one producer per isolated run
database. Do not run two trials concurrently against the same database.

Raw output belongs under ignored `runs/<run-id>/`. Only sanitized summaries
belong under `results/storage/`. No DSN or password is written to committed
evidence; scripts print endpoint labels without credentials.

## 3. Tooling

| Tool | Purpose |
| --- | --- |
| `storage/scripts/capture_expected.py` | Independent audit consumer; snapshots partition ends and exports every valid Kafka event ID. |
| `storage/scripts/analyze_storage.py` | Compares the expected manifest with stored rows; reports missing/unexpected IDs, critical loss, camera-sequence gaps, and optional duplicate-attempt counters. |
| `storage/scripts/probe_storage.py` | Probe-level write/retry loop through the real `PostgresSink`, optional read-endpoint visibility checks, JSONL outcomes and action markers. |
| `storage/scripts/run_trial.py` | One isolated producer/two-worker trial with baseline capture, kill -9 or PostgreSQL restart, drain wait, expected capture and reconciliation. |
| `storage/scripts/metrics_summary.py` | Defensive worker/producer JSONL aggregation. `*_total` values are window counts, not lifetime totals. |
| `storage/scripts/collect_results.py` | Writes sanitized `run_manifest.json`, `crash_trials.csv`, and restart rehearsal JSON under `results/storage/`. |
| `storage/scripts/benchmark_dashboard.py` | Loads a 300k fixture with `COPY`, runs `ANALYZE`, benchmarks the dashboard's exact query set uncached/cached/under active ingestion, and records p50/p95. |

### Manual expected capture and analysis

After a producer has stopped, replay its topic with a disposable audit group:

```bash
export PYTHONPATH=app:.
python -m storage.scripts.capture_expected \
  --topic p3-run-<run-id> --run-id <run-id> \
  --output runs/<run-id>/expected.json

python -m storage.scripts.analyze_storage \
  --expected runs/<run-id>/expected.json \
  --database-url postgresql://postgres:traffic@localhost:5432/p3_run_<run-id> \
  --metrics-glob 'runs/<run-id>/*.jsonl' \
  --output runs/<run-id>/analysis.json
```

The capture uses direct partition assignment, `enable.auto.commit=false`, and a
throwaway group id. It never joins the worker group and never changes the
worker's offsets. It fails if a partition's low watermark is non-zero (records
expired), if the topic is empty, or if the captured offset range is incomplete.

`analyze_storage.py` exits 0 after a completed analysis. Add `--fail-on-loss` to
exit 2 when Kafka-confirmed IDs are missing, or `--fail-on-any` to also fail on
unexpected rows or input collisions. Probe-prefixed cameras (`probe-`) are
excluded by default and counted separately.

### Why this is stronger than row counts

`count(*) == count(DISTINCT event_id)` proves uniqueness, not completeness. A
sequence-gap query misses leading and trailing loss. Reconciliation names every
Kafka-confirmed event ID that is absent, and separately reports:

- critical loss (`high` + `critical`, matching `worker.processing.is_critical`);
- unexpected stored rows (wrong run database or unexcluded probes);
- camera-sequence gaps in both expected input and stored rows;
- input collisions (different event IDs sharing `camera_id, sequence`) as an
  input problem rather than storage loss;
- malformed Kafka records (poison pills the worker skips), which are not
  expected stored rows.

## 4. Crash trials

The recorded matrix used one producer, two workers, a four-partition topic,
`EVENTS_PER_SECOND=60`, `PROCESSING_COST_SECONDS=0.02`,
`METRICS_INTERVAL_SECONDS=0.5`, a 15-second producer run and a `kill -9` at
8 seconds. The producer's measured delivery rate was about 59.98 events/s in
every trial, so the producer was not the bottleneck.

Run one trial:

```bash
export PYTHONPATH=app:. ADMIN_DATABASE_URL=postgresql://postgres:traffic@localhost:5432/postgres
python -m storage.scripts.run_trial \
  --run-id p3-effectively_once-t1-$(date +%s) \
  --strategy effectively_once \
  --duration-seconds 15 --crash-after-seconds 8 \
  --events-per-second 60 --camera-count 50 \
  --processing-cost-seconds 0.02 --metrics-interval-seconds 0.5
```

Repeat each strategy at least three times:

```bash
BASE=$(date +%s)
for strategy in at_least_once effectively_once at_most_once; do
  for i in 1 2 3; do
    python -m storage.scripts.run_trial \
      --run-id p3-$strategy-t$i-$BASE --strategy "$strategy" \
      --duration-seconds 15 --crash-after-seconds 8 \
      --events-per-second 60 --camera-count 50 \
      --processing-cost-seconds 0.02 --metrics-interval-seconds 0.5
  done
done
```

`run_trial` records a baseline (database counts, topic end offsets, committed
offsets, lag, worker PIDs), SIGKILLs one explicitly identified test worker,
stops the producer cleanly, waits for the survivor to reach the captured topic
ends, captures the expected manifest, runs reconciliation, aggregates metrics,
and runs `app/scripts/analyze_recovery.py`.

Outputs per run:

```text
runs/<run-id>/result.json       compact trial result
runs/<run-id>/analysis.json     full reconciliation report
runs/<run-id>/expected.json     expected Kafka event IDs
runs/<run-id>/baseline.json     pre-kill baseline
runs/<run-id>/recovery.txt      Person 2's rebalance/detection analysis
runs/<run-id>/producer.jsonl    raw producer metrics
runs/<run-id>/worker-*.jsonl    raw worker metrics
runs/<run-id>/*.log             process logs
```

### Expected and honest outcomes

- `at_least_once` and `effectively_once`: after the survivor drains, every
  expected valid ID should be present. A missing ID is a failure for that
  trial, not a detail to hide.
- `at_most_once`: a kill can lose the event committed before processing. The
  recorded matrix lost 1 event in 1 of 3 trials; a random kill does not promise
  a loss in every trial.
- `duplicates_suppressed`: the random kills did not hit the narrow window
  between the sink commit and the Kafka offset commit, so the nine crash trials
  observed 0 duplicate attempts. That is not proof the sink cannot deduplicate.
  Deterministic replay is demonstrated separately:

```bash
TEST_DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic_test_p3_prompt4 \
  PYTHONPATH=app:. python -m pytest storage/tests/test_storage_replay_integration.py -q
```

The same event written through two `PostgresSink` instances returns `True`
then `False`, increments `written=1`/`duplicates=1`, and leaves exactly one
row. `results/storage/deterministic_replay.json` records one such run.

Metrics sums are lower bounds for killed workers: `*_total` resets each sample,
and `kill -9` loses the final partial window and the `worker_stopped` lifetime
counters. Reconcile against expected IDs, not metrics alone.

## 5. PostgreSQL restart rehearsal

This measures the baseline one-reconnect/one-retry sink, not a G3-approved
recovery policy. Local restart is not replicated RDS failover.

Without external intervention:

```bash
python -m storage.scripts.run_trial \
  --run-id p3-restart-noext-$(date +%s) --strategy effectively_once \
  --duration-seconds 18 --restart-postgres-after-seconds 8 \
  --events-per-second 60 --camera-count 50 \
  --processing-cost-seconds 0.02 --metrics-interval-seconds 0.5
```

With an explicitly labelled external worker restart (still not proof the
original worker survived):

```bash
python -m storage.scripts.run_trial \
  --run-id p3-restart-external-$(date +%s) --strategy effectively_once \
  --duration-seconds 18 --restart-postgres-after-seconds 8 \
  --restart-workers-after-db \
  --events-per-second 60 --camera-count 50 \
  --processing-cost-seconds 0.02 --metrics-interval-seconds 0.5
```

The no-intervention trial found both original workers exited with code 1,
598/1077 expected IDs were absent, and 144 critical events were absent. That is
the G3 blocker. The external-restart trial drained the backlog to 0 missing,
but its status is `completed_after_external_restart`; it must never be reported
as sustained worker survival.

## 6. Storage probe rehearsal

The probe uses the real `PostgresSink` but keeps the same event ID and sequence
pending while retrying at a bounded interval. That probe-level retry is not the
worker's sink contract.

No reader was configured for the local run, so replica visibility is explicitly
unavailable rather than zero lag:

```bash
export PYTHONPATH=app:.
RUN=probe-local-$(date +%s)
python -m storage.scripts.probe_storage \
  --database-url postgresql://postgres:traffic@localhost:5432/traffic_probe_p3_prompt4 \
  --run-id "$RUN" \
  --interval-seconds 0.5 --duration-seconds 20 \
  --action-after-seconds 5 \
  --action-command "docker compose restart postgres" \
  --output "runs/$RUN/probe.jsonl"
```

The action scheduler runs the local command in a background thread and writes
`action_requested`/`action_completed` markers. Do not put an unapproved AWS
command here. For AWS, G2 must supply the authorized failover action and
operator.

Raw records include UTC timestamps for cross-system correlation and
`monotonic_elapsed_seconds` for within-process gaps. Use
`storage.scripts.probe_storage.summarize_probe_records` or the saved
`results/storage/probe_local_rehearsal.json`. `first_success_after_action_requested`
can include a write that succeeded before the outage began; prefer
`first_success_after_action_completed_seconds`,
`success_gap_across_last_error_seconds`, and
`max_last_success_to_next_success_gap_seconds`, with their definitions stated.

## 7. Dashboard benchmark

Use the separate performance database (never the loss-trial database):

```bash
export PYTHONPATH=app:.
python -m storage.scripts.benchmark_dashboard \
  --database-url postgresql://postgres:traffic@localhost:5432/traffic_perf_p3_prompt4 \
  --rows 300000 --repetitions 20 --load-fixture \
  --active-ingestion-seconds 20 \
  --output results/storage/dashboard_benchmark.json \
  --csv results/storage/dashboard_benchmark.csv
```

The fixture is generated with deterministic IDs/seed, loaded by `COPY`, and
followed by `ANALYZE`. The benchmark imports the dashboard's
`build_event_queries()` and `fetch_event_summary()`, so it measures the same SQL
as the UI. It records host/DB metadata, p50/p95 for every query in six filter
scenarios, the whole summary bundle, a TTL cache path matching the dashboard's
`min(refresh, 2s)` cache, and a local active-ingestion phase using
`probe_storage.py`. If any query p95 exceeds one second it runs
`EXPLAIN (ANALYZE, BUFFERS)` and saves the plan.

Recorded result: 300,000 rows loaded in 3.837 s with `ANALYZE` in 0.195 s;
PostgreSQL 16.13 primary; maximum query p95 29.279 ms, maximum bundle p95
134.538 ms, under 16.70 s of active ingestion maximum p95 134.707 ms. Cached
bundle p95 was at most 0.003 ms (cache hit, not a database measurement). See
`results/storage/dashboard_benchmark.json` for every scenario and the host
metadata.

## 8. Collecting sanitized results

```bash
export PYTHONPATH=app:.
python -m storage.scripts.collect_results \
  --result-glob 'runs/p3-*/result.json' \
  --output-dir results/storage \
  --postgres-version 16.13 \
  --database-topology 'local Docker Compose PostgreSQL 16.13 single primary; no replica'
```

This writes:

- `results/storage/run_manifest.json` — all trial settings and compact outputs;
- `results/storage/crash_trials.csv` — one row per trial;
- `results/storage/postgres_restart_rehearsal.json` — restart trials only.

The probe summary and deterministic replay JSON were produced with the
commands above and the helper functions in
`storage/scripts/probe_storage.py`; both retain the raw evidence path under
ignored `runs/` and no credentials.

## 9. Tests

Unit tests (no database):

```bash
PYTHONPATH=app:. python -m pytest app/tests dashboard/tests storage/tests -m 'not integration'
```

Integration tests against an explicitly disposable database:

```bash
export TEST_DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic_test_p3_prompt4
PYTHONPATH=app:. python -m pytest app/tests dashboard/tests storage/tests -m integration
```

Full suite:

```bash
TEST_DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic_test_p3_prompt4 \
  PYTHONPATH=app:. python -m pytest app/tests dashboard/tests storage/tests
```

Storage-only tests:

```bash
PYTHONPATH=app:. python -m pytest storage/tests -m 'not integration'
TEST_DATABASE_URL=... PYTHONPATH=app:. python -m pytest storage/tests -m integration
```

## 10. Cleanup and destructive warnings

- **Do not use `docker compose down -v` as routine cleanup.** It deletes the
  named PostgreSQL volume and all application data.
- Drop only explicitly disposable run databases/topics. `run_trial --cleanup`
  does this automatically after a successful trial; otherwise inspect the
  `settings.topic` and `settings.database` fields in `result.json` first.
- `kill -9` must target only the PID recorded in `baseline.json`/`result.json`
  for that test trial. Never kill an unrelated process by name.
- The PostgreSQL restart rehearsal stops the local Compose database. Do not run
  it against a shared environment or while another agent is using the same
  Compose instance.
- Never commit `runs/`, `.env`, DSNs, AWS credentials, or screenshots containing
  credentials. `results/storage/` contains only sanitized summaries.

Example disposable cleanup (verify names first):

```bash
docker exec traffic-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --delete --topic p3-run-<run-id>
psql -h localhost -U postgres -d postgres \
  -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='p3_run_<run-id>' AND pid <> pg_backend_pid()" \
  -c 'DROP DATABASE IF EXISTS "p3_run_<run-id>"'
```

## 11. Blockers and limitations

- **G2/AWS:** no RDS, read replica, failover, TLS/CA or AWS monitoring evidence
  exists. All AWS-dependent conclusions are pending.
- **G3:** sustained worker recovery across a multi-second/minute outage is not
  implemented or approved. The baseline sink makes one reconnect and one insert
  retry; the local restart killed both workers. Do not claim sustained survival.
- **No readable replica locally:** Multi-AZ standby is not readable; replica
  visibility stays unavailable without `READ_DATABASE_URL`. The probe's local
  summary records that explicitly.
- **Random crash windows:** a random `kill -9` may not land between the sink
  commit and offset commit. Deterministic replay tests, not a fabricated
  duplicate count, demonstrate idempotency.
- **Metrics transport:** worker JSONL is local only; AWS files need operator
  synchronization. The dashboard does not collect remote logs.
- **Dashboard caching:** the benchmark's TTL cache models the UI boundary; the
  recorded cached p95 is a cache-hit latency, not a database query time.
