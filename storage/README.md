# Storage & replication — Person 3

PostgreSQL schema, the worker's idempotent sink, a local dashboard, and the
storage/replication experiments. The `events.event_id` primary key turns
at-least-once delivery into an exactly-once row effect; the second unique key
on `(camera_id, sequence)` supports gap detection.

## Status

| Area | State |
| --- | --- |
| Schema and contract tests | Implemented |
| `PostgresSink` and `build_sink()` wiring | Implemented |
| Local dashboard and replica-status panel | Implemented (local only) |
| Crash trials, reconciliation, deterministic replay | Implemented and recorded |
| Dashboard query benchmark | Implemented and recorded |
| Local PostgreSQL restart rehearsal and storage probe | Implemented and recorded |
| AWS/RDS failover and read-replica evidence | **Blocked on G2** — no RDS endpoint, TLS, credentials or authorized failover action |
| Sustained worker recovery across a multi-second outage | **Blocked on G3** — the original workers do not survive a PostgreSQL restart |

The recorded numbers are local PostgreSQL 16.13 / Docker Compose evidence. They
are not AWS results. See
[`docs/storage-replication.md`](../docs/storage-replication.md) for the full
report and [`results/storage/`](../results/storage/) for sanitized evidence.

## What is implemented

| Path | Purpose |
| --- | --- |
| `storage/schema.sql` | Ten-column `events` table, both unique keys, check constraints and dashboard indexes |
| `app/worker/sink.py` | `Sink` protocol, `InMemorySink`, `PostgresSink`, `build_sink()` |
| `app/worker/main.py` | Builds the configured sink and logs `written`/`duplicates` at shutdown |
| `app/worker/processing.py` | Validates `event_type` before a bad event stalls its partition |
| `app/config.py`, `app/.env.example` | `DATABASE_URL` configuration; blank selects `InMemorySink` |
| `dashboard/` | Streamlit worker-health, stored-event and replica-status dashboard |
| `storage/scripts/` | Capture, reconciliation, crash-trial, probe, benchmark and reporting tools |
| `storage/tests/`, `app/tests/`, `dashboard/tests/` | Contract, sink, dashboard and experiment tests |
| `results/storage/` | Sanitized local evidence used by the report |

## The contract

`app/events/schema.py` is authoritative. The table mirrors the `TrafficEvent`
dataclass, so changing one means changing the other.

| Column | Type | Notes |
| --- | --- | --- |
| `event_id` | `uuid` | primary key; the dedup key |
| `camera_id` | `text` | not null; also the Kafka partition key |
| `sequence` | `bigint` | not null; per-camera, assigned at generation |
| `event_type` | `text` | not null; one of `EVENT_TYPES` |
| `severity` | `text` | not null; one of `SEVERITIES` |
| `detected_at` | `timestamptz` | not null; ISO string from the generator |
| `confidence` | `double precision` | not null; 0.0–1.0 inclusive |
| `location` | `jsonb` | not null, default `'{}'` |
| `processed_at` | `timestamptz` | null until handled |
| `processed_by` | `text` | null until handled |

Constraints:

- `UNIQUE (event_id)` — makes a reprocessed event one row, not two.
- `UNIQUE (camera_id, sequence)` — gap detection uses this pair; a different
  UUID with an already-used pair is a conflicting insert.
- `CHECK` on `event_type` and `severity`, mirroring the tuples in
  `app/events/schema.py`.
- `CHECK` on `confidence` (`0.0–1.0`) and non-empty `camera_id`, mirroring
  worker validation.

Indexes for the dashboard: `(detected_at)`, `(event_type, severity)` and
`(processed_by)`.

The schema bootstrap is repeatable but is **not** a migration. `CREATE TABLE IF
NOT EXISTS` leaves an incompatible existing table untouched; inspect it and
apply a reviewed migration instead. The worker never creates or migrates
tables at startup.

## Sink behaviour

The `Sink` protocol has three requirements:

1. **`write(event) -> bool`** — `True` only when a row was actually inserted.
   `PostgresSink` uses `cursor.rowcount == 1`; a conflict returns `False` and
   increments `duplicates`.
2. **`close()`** — must tolerate being called twice.
3. **`.written` and `.duplicates`** — logged by `worker/main.py` at shutdown.

Implementation notes:

- `INSERT ... ON CONFLICT DO NOTHING` has **no conflict target**. There are two
  unique constraints; naming only `event_id` would let a
  `(camera_id, sequence)` collision raise instead of being absorbed.
- One transaction per event. Batching would blur the boundary the failure
  experiment measures.
- Schema and `INSERT` privilege are verified in `__init__`, so a misconfigured
  database fails at startup instead of on the first event.
- One `psycopg.OperationalError` discards the connection, reconnects from the
  original endpoint, and retries the same event once. The insert is idempotent,
  so the retry is safe; a second failure is propagated.
- A lost commit acknowledgement can make the retry observe a conflict and
  return `False`. Row effects remain exactly-once, but process counters are
  observed outcomes rather than a perfect physical-insert audit.
  Reconciliation against stored `event_id`s is the audit.
- `detected_at`/`processed_at` are cast with `%s::timestamptz`; `location` is
  adapted as `jsonb`.
- `build_sink()` returns `PostgresSink` when `DATABASE_URL` is non-blank,
  otherwise `InMemorySink`. A configured but broken database fails startup; it
  never silently falls back to memory.

## Local setup

From the repository root:

```bash
python3 -m venv app/.venv
source app/.venv/bin/activate
python -m pip install -r app/requirements.txt -r app/requirements-dev.txt

docker compose up -d postgres
export DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f storage/schema.sql
```

Then run the worker from `app/`, as in the root README:

```bash
cd app
WORKER_ID=worker-1 python -m worker.main
```

Use `COMMIT_STRATEGY=effectively_once` for the deduplicating storage path.
`DATABASE_URL` is the only storage switch; leave it blank for `InMemorySink`.

## Dashboard

Install the separate dashboard dependencies and run Streamlit from the
repository root:

```bash
python -m pip install -r dashboard/requirements.txt
PYTHONPATH=app:. python -m streamlit run dashboard/app.py \
  --server.address 127.0.0.1
```

Set `DATABASE_URL` for stored-event reads and, optionally,
`READ_DATABASE_URL` for a real readable replica. Set `METRICS_GLOB` to local
worker JSONL files for worker health. With no read endpoint the panel reports
**not configured / not applicable**, never “healthy, zero lag”. See
[`dashboard/README.md`](../dashboard/README.md) for every setting and panel
definition.

## Verification

Unit tests require no services:

```bash
PYTHONPATH=app:. python -m pytest app/tests dashboard/tests storage/tests \
  -m 'not integration'
```

Integration tests require an explicitly supplied disposable database. The
schema is applied by the test fixture:

```bash
export TEST_DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic_test_p3
PYTHONPATH=app:. python -m pytest app/tests dashboard/tests storage/tests \
  -m integration
```

Coverage includes:

- all ten fields round-tripping, including timezone-preserving timestamps;
- duplicate `event_id` and `(camera_id, sequence)` conflicts leaving one row;
- separate sink instances sharing deduplication;
- one reconnect/one retry, second-failure propagation, and idempotent `close()`;
- missing table, missing columns, malformed DSN and missing `INSERT` privilege;
- dashboard filters, read-only transactions, bounded queries and replica states;
- expected-ID reconciliation, probe summaries, metric parsing and trial tooling.

## Experiments and evidence

The reproducible runbook is [`experiments.md`](experiments.md); tooling lives
under [`scripts/`](scripts/) and sanitized results under
[`results/storage/`](../results/storage/). The report is
[`docs/storage-replication.md`](../docs/storage-replication.md).

Recorded local highlights:

- **Crash trials:** post-write strategies had no missing expected IDs in 3/3
  trials each. `at_most_once` lost one event in one of three random trials.
- **Duplicate suppression:** random kills produced no duplicate attempts;
  deterministic replay through two `PostgresSink` instances returned `True`
  then `False`, counted one duplicate, and left one row.
- **Local PostgreSQL restart:** without intervention both original workers
  exited and 598/1077 expected IDs were missing — the G3 blocker. With an
  external worker restart, replacements drained the idempotent table.
- **Probe rehearsal:** measured failed attempts, first success after the last
  error, and explicit replica unavailability rather than inventing zero lag.
- **Dashboard benchmark:** 300,000 rows, 20 repetitions per scenario; maximum
  query p95 was 29.279 ms and maximum bundle p95 134.538 ms, comfortably under
  the one-second target.

Do not report these as RDS or failover results. Multi-AZ and a read replica are
not the same thing: a Multi-AZ standby is not readable, so the dashboard's
replica panel needs an actual read replica.

## Open blockers

- **G2:** Person 1 has not supplied RDS version/topology, writer or reader
  endpoints, TLS/CA configuration, credentials, bootstrap data or an
  authorized failover action. AWS-dependent work is ready but not run.
- **G3:** there is no approved sustained-outage retry policy. A local
  PostgreSQL restart exhausted the sink's one reconnect/one retry and both
  original workers exited. Do not claim sustained worker recovery.
- No readable replica is available locally, so replica visibility remains
  unavailable rather than a green zero-lag state.
- The dashboard and metrics transport are local-only; AWS worker metrics must
  be copied or synchronized by an operator.

## References

| File | What it settles |
| --- | --- |
| `app/events/schema.py` | Columns, nullability, event types and severities |
| `storage/schema.sql` | Table, unique keys, checks and indexes |
| `app/worker/sink.py` | `Sink` contract, `PostgresSink`, `build_sink()` |
| `app/worker/processing.py` | Validation the table constraints mirror |
| `app/worker/main.py` | Sink lifecycle and shutdown counters |
| `app/metrics/emit.py` | The JSONL the dashboard reads |
| `dashboard/README.md` | Dashboard settings, panels and limitations |
| `docs/storage-replication.md` | Recorded local evidence and blockers |
| `storage/experiments.md` | Exact reproduction commands and cleanup rules |
