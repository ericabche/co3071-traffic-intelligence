# Agent handoff — Prompt 4 complete (P3-05, local P3-06, local P3-07)

Date: 2026-11-04
Repository: `/home/naman/distri_project`
Working directory used: `/home/naman/distri_project/storage`

Read `storage/agenticplan.md` first. It remains the authoritative plan and now
contains the Prompt 4 execution-log entry. This file is the handoff to Prompt 5
(AWS-dependent P3-06). No commits, AWS mutations, deployments, or failovers were
performed. Preserve all uncommitted working-tree changes.

## Status

| Task | State |
| --- | --- |
| P3-01 local database/shared wiring | complete |
| P3-02 schema and contract tests | complete |
| P3-03 sink/factory/resilience/worker smoke | complete |
| P3-04 dashboard data/UI | complete (local only) |
| P3-05 reconciliation and local failure rehearsal | **complete** |
| P3-06 probe | tooling + local rehearsal **complete**; AWS experiment **blocked on G2** |
| P3-07 performance/report/handoff | local parts complete; Person 1 AWS handoff bullet open |

G2 remains blocked: no Person 1 handoff supplies RDS version/topology, writer or
reader endpoint/DSN, TLS/CA, network access, bootstrap, least-privilege
credentials, or an authorized failover action. `infra/` still contains only its
placeholder README.

G3 remains unapproved and unimplemented. The local PostgreSQL restart killed
both original workers; do not claim sustained worker recovery.

## Prompt 4 changes

### New storage tools

| File | Purpose |
| --- | --- |
| `storage/scripts/manifest.py` | Expected-event manifest dataclasses, coverage validation, JSON round-trip, input-collision detection. |
| `storage/scripts/capture_expected.py` | Independent bounded audit consumer; snapshots watermarks, direct-assigns partitions, never joins/touches worker group. Fails on expired/empty/incomplete topics. |
| `storage/scripts/analyze_storage.py` | Expected-ID reconciliation against PostgreSQL; missing/unexpected IDs, critical loss, camera-sequence gaps, input collisions, probe exclusion, optional metrics summary. |
| `storage/scripts/metrics_summary.py` | Defensive JSONL parsing and window-total aggregation; distinguishes attempts from rows. |
| `storage/scripts/probe_storage.py` | Probe through real `PostgresSink`; pending event ID/sequence reuse, bounded probe-level retry, UTC + monotonic records, reader visibility, action markers, redaction, summary function. |
| `storage/scripts/run_trial.py` | One isolated producer/two-worker trial with unique topic/group/DB; baseline, SIGKILL or PostgreSQL restart, drain, expected capture, reconciliation, recovery analysis. |
| `storage/scripts/benchmark_dashboard.py` | 300k COPY fixture + ANALYZE; benchmarks the dashboard's exact query objects uncached, cached, and under active ingestion; p50/p95 and EXPLAIN on slow queries. |
| `storage/scripts/collect_results.py` | Sanitized `run_manifest.json`, `crash_trials.csv`, restart rehearsal JSON; relative evidence paths. |
| `storage/scripts/util.py` | DSN-safe labels/redaction, nearest-rank percentiles, JSON-safe conversion. |

`dashboard/data.py` now exposes `EventQuery` and `build_event_queries()`; the
dashboard summary and benchmark execute the same query objects.

### New tests

`storage/tests/`: conftest plus manifest, capture replay, analysis/report,
metrics summary, probe state machine/summary, benchmark helpers, trial helpers,
collector, and real-PostgreSQL analysis/replay integration tests.

### New docs/results

- `storage/experiments.md` — exact runbook, isolation rules, destructive warnings.
- `docs/storage-replication.md` — report section with local results and blockers.
- `docs/README.md`, `dashboard/README.md`, `storage/README.md` — links.
- `results/storage/` — sanitized manifest, crash CSV, restart/probe/replay
  evidence, benchmark JSON/CSV. Raw JSONL/logs remain under ignored `runs/`.

## Recorded local results

Crash matrix: one producer, two workers, four partitions, 60 events/s target,
50 cameras, 0.02 s processing cost, 0.5 s metrics interval, 15 s run, `kill -9`
at 8 s. Producer delivered ~59.98 events/s in every trial. Expected IDs came
from the independent audit consumer after the producer stopped.

| Strategy | Trials | Expected IDs | Missing | Critical missing | Duplicate attempts |
| --- | ---: | ---: | ---: | ---: | ---: |
| `at_least_once` | 3 | 899 each | 0 | 0 | 0 |
| `effectively_once` | 3 | 899, 899, 898 | 0 | 0 | 0 |
| `at_most_once` | 3 | 899 each | 0, 0, **1** | 0 | 0 |

- All nine drained topic end offsets; survivor drain waits 10.61–11.61 s.
- Crash detection from `app/scripts/analyze_recovery.py`: 13.0–13.6 s
  (`session.timeout.ms=10000` + metrics/assignment resolution). Catch-up
  0.54–3.18 s (mean 1.65 s); total partition outage 13.66–16.35 s.
- `at_most_once` lost one event in one of three random trials (1/2697, 0.037%).
  The other two lost none. Do not promise loss on every random kill.
- Random kills observed 0 duplicate attempts because the write→offset-commit
  window is narrow. Deterministic replay through two `PostgresSink` instances
  returned True then False, `written=1`/`duplicates=1`, one row.
  Evidence: `results/storage/deterministic_replay.json`.

PostgreSQL restart rehearsal (`docker compose restart postgres`, local only):

| Trial | Restart | Original workers | Missing | Critical missing | Drain |
| --- | ---: | --- | ---: | ---: | --- |
| no intervention | 3.516 s | both exit 1 | 598/1077 | 144/257 | no worker alive |
| external worker restart | 0.746 s | both exit 1; replacements | 0/1078 | 0/216 | complete |

The no-intervention result is the G3 blocker. The external-restart result is
labelled `completed_after_external_restart`; it is not original-worker survival.

Probe local rehearsal: 40 attempts, 37 acknowledged, 3 operational failures,
one event retried across 4 attempts, interval 0.5 s, action command
`docker compose restart postgres` at 5 s:

- first success after action completed: 0.444 s
- first success after last error: 0.527 s
- last-success-to-next-success gap across outage: 2.045 s
- 37 replica-visibility samples explicitly unavailable (no `READ_DATABASE_URL`)

Do not use `first_success_after_action_requested` (0.047 s) as a recovery
number; one write succeeded after the request marker but before the outage.

Dashboard benchmark: 300,000 rows, PostgreSQL 16.13 primary, local Compose,
AMD Ryzen 7 7840HS/16 logical CPUs. COPY load 3.837 s, ANALYZE 0.195 s, 20 reps
per scenario. Max query p95 29.279 ms; max bundle p95 134.538 ms; active-
ingestion max p95 134.707 ms (315 probe rows over 16.70 s); cached bundle p95
≤0.003 ms (cache hits only). Subsecond target met.

## Verification

```text
docker compose config --quiet -> exit 0
PYTHONPATH=app:. pytest app/tests dashboard/tests storage/tests -m 'not integration'
  -> 109 passed, 31 deselected
TEST_DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic_test_p3_prompt4
  PYTHONPATH=app:. pytest app/tests dashboard/tests storage/tests
  -> 140 passed
PYTHONPATH=app:. pytest storage/tests -m 'not integration'
  -> 40 passed, 2 deselected
python -m compileall storage dashboard app/tests app/worker app/config.py -> ok
git diff --check -> clean
```

Evidence paths:

```text
results/storage/run_manifest.json
results/storage/crash_trials.csv
results/storage/postgres_restart_rehearsal.json
results/storage/probe_local_rehearsal.json
results/storage/deterministic_replay.json
results/storage/dashboard_benchmark.json
results/storage/dashboard_benchmark.csv
runs/p3-*-1793747527/                      (9 crash trials, ignored)
runs/p3-restart-noext-1793747792/          (G3 finding, ignored)
runs/p3-restart-external-1793747792/       (external restart, ignored)
runs/probe-local-1793747439/               (probe JSONL, ignored)
```

## Environment state

- Docker Compose services are running and healthy:
  - `traffic-postgres` — `postgres:16.13-alpine`, host port 5432.
  - `traffic-kafka` — `apache/kafka:3.8.0`, host port 9092.
- Host PostgreSQL service remains stopped so Compose can bind 5432.
- `app/.venv`: Python 3.13.13; pytest 9.2.0, psycopg 3.3.7,
  confluent-kafka 2.5.3, streamlit 1.66.1, pandas 3.1.0.
- Kafka worker/producer processes need `LD_LIBRARY_PATH=/usr/local/lib` on this
  host because confluent-kafka 2.5.3 was built locally; this is not a repo change.
- Disposable local databases:
  - `traffic_test_p3_prompt4` — pytest integration.
  - `traffic_perf_p3_prompt4` — 300k benchmark.
  - `traffic_probe_p3_prompt4` — probe rehearsal.
  - `p3_run_p3_*` — per-trial run databases (kept for inspection).
- Local example DSNs use `postgres:traffic@localhost:5432`; these are not AWS
  credentials.

## What Prompt 5 must do

Prompt 5 is the AWS-dependent portion of P3-06. Before anything else:

1. Read G2 in `storage/agenticplan.md` and search for Person 1's handoff
   (currently absent; `infra/README.md` is a placeholder).
2. Confirm and record, without guessing: PostgreSQL version, topology
   (Multi-AZ standby vs readable replica), writer/reader endpoints, TLS/CA,
   network access, database/schema bootstrap, least-privilege credentials, and
   the **authorized** failover procedure/operator.
3. **Do not trigger failover, promotion, deployment, or any AWS mutation yet.**
   Present the exact experiment procedure, prerequisites, expected effects,
   measurement limitations, and cost/risk, then request explicit authorization.
4. Only after authorization run the approved procedure. Distinguish:
   - writer storage availability (request-to-first-success and success gaps);
   - actual reader visibility delay (polling uncertainty; unavailable samples);
   - worker identity/restarts and expected-ID reconciliation.
5. Keep `storage/scripts/probe_storage.py` probe-level retry explicit; it is not
   proof of worker recovery. Keep `--action-command` local-only until the AWS
   action is approved. Redact credentials.
6. Never label the local PostgreSQL restart, probe or benchmark as AWS failover
   evidence. If G2 inputs are missing, report **blocked**, not simulated success.

## Constraints and gotchas

- Do not move Kafka commit points, add sustained retries, batch sink writes, add
  an ORM/pool, or change `InMemorySink`/`PostgresSink` semantics without the
  person-2/G3 approval process.
- Keep `ON CONFLICT DO NOTHING` targetless; both unique keys must be absorbed.
- `duplicates` includes camera/sequence collisions; 0 observed random attempts is
  not proof of deduplication.
- Run integration tests only with `TEST_DATABASE_URL`.
- Never report a Multi-AZ standby as a readable replica; no reader means
  visibility is unavailable, not zero lag.
- Raw runs and logs are ignored; only sanitized `results/storage/` is committed.
- Do not commit, deploy, or mutate AWS unless explicitly authorized.
