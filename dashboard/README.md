# Dashboard — Person 3

A small local Streamlit dashboard for worker health, stored-event counts and
the configured read endpoint. It is read-only, local-only and performs no AWS
access. The data, metrics and replica layers are ordinary Python modules so
they can be tested without starting Streamlit.

## Experiments, benchmarks and report

- [Storage experiment runbook](../storage/experiments.md): isolated crash
  trials, expected-ID reconciliation, PostgreSQL restart rehearsal, probe and
  the 300k-row dashboard benchmark commands.
- [Storage and replication report](../docs/storage-replication.md): recorded
  local results and G2/G3 blockers.
- [Sanitized evidence](../results/storage/): trial manifest, crash table,
  restart and probe summaries, benchmark JSON/CSV.

The benchmark at `storage/scripts/benchmark_dashboard.py` imports
`dashboard.data.build_event_queries()`/`fetch_event_summary()` so it measures
the same SQL as the UI. The recorded 300k-row local run met the subsecond
target; cached timings are cache-hit latency, not database latency.

## Install

From the repository root:

```bash
python3 -m venv app/.venv          # if it does not already exist
source app/.venv/bin/activate
python -m pip install -r app/requirements.txt -r app/requirements-dev.txt
python -m pip install -r dashboard/requirements.txt
```

The dashboard dependencies are pinned in `dashboard/requirements.txt` and are
deliberately kept out of the worker runtime requirements.

## Configure

The dashboard reads only these environment variables. `.env` is not loaded
automatically; export the variables or source a file in your shell.

| Variable | Default | Meaning |
| --- | --- | --- |
| `DATABASE_URL` | unset | Writer DSN. Used for event reads when no reader is selected, and for the writer/replica role panel. |
| `READ_DATABASE_URL` | unset | Optional readable replica DSN. With no value, replica monitoring is **not configured / not applicable**, never “healthy, zero lag”. |
| `METRICS_GLOB` | unset | Explicit local path or glob for worker JSONL files, for example `/tmp/runs/<run-id>/worker-*.jsonl`. Only this pattern is expanded; the dashboard does not scan the filesystem. |
| `METRICS_INTERVAL_SECONDS` | `2` | Interval the workers used when writing samples. Health uses a stale threshold of `max(3 * interval, 5 seconds)`. |
| `DASHBOARD_REFRESH_SECONDS` | `2` | Timed refresh interval, implemented with the pinned Streamlit version's `st.fragment(run_every=...)`. The cache TTL is capped at this value and at 2 seconds. |
| `DASHBOARD_RATE_WINDOW_SECONDS` | `60` | Shared wall-clock window used to combine interval `*_total` counts into rates. |
| `DASHBOARD_CONNECT_TIMEOUT_SECONDS` | `3` | Bounded connection timeout. |
| `DASHBOARD_STATEMENT_TIMEOUT_MS` | `2000` | Bounded statement timeout for every dashboard query. |
| `DASHBOARD_RECENT_EVENTS` | `100` | Recent-events limit; hard-clamped to 100. |
| `DASHBOARD_BUCKET_INTERVAL_SECONDS` | `300` | Detected-time bucket width. |
| `DASHBOARD_BUCKET_LIMIT` | `288` | Maximum buckets returned; older buckets are marked as omitted. |

Example (replace `<run-id>` with a real recorded run):

```bash
export DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic
export METRICS_GLOB="$PWD/runs/<run-id>/worker-*.jsonl"
export METRICS_INTERVAL_SECONDS=2
export DASHBOARD_REFRESH_SECONDS=2
PYTHONPATH=app:. python -m streamlit run dashboard/app.py \
  --server.address 127.0.0.1
```

Add `READ_DATABASE_URL` only for a real readable endpoint. Do not commit DSNs,
AWS credentials or screenshots containing them.

### Read-only credentials

The dashboard opens short-lived connections, sets `read_only`, and also asks
PostgreSQL for `default_transaction_read_only=on`. Those are defence in depth,
not a replacement for least privilege. A local example role is:

```sql
CREATE ROLE dashboard_reader LOGIN PASSWORD '<choose-a-local-password>';
GRANT CONNECT ON DATABASE traffic TO dashboard_reader;
GRANT USAGE ON SCHEMA public TO dashboard_reader;
GRANT SELECT ON events TO dashboard_reader;
```

The dashboard never displays a raw DSN; it shows a host/port/database/user
label and sanitizes connection errors.

## What the panels mean

### Worker health

Health comes from recent metrics records, **not** from historical
`processed_by` values in the events table. A worker is:

- `active` when its latest metrics record is within the stale threshold;
- `stopped` when the latest lifecycle record is `worker_stopped`;
- `stale/no heartbeat` when its latest record is older than the threshold;
- `unknown` when no parseable records exist.

A stale file means the dashboard has no recent heartbeat. It does **not** prove
the worker crashed: the file may not have been synchronized, the process may be
blocked, or the metrics transport may have failed.

`partitions_assigned` and `partitions_revoked` records are replayed in order so
the panel shows currently owned partitions, not every partition ever seen.

### Processed versus stored

`processed` from the worker metrics means handled attempts, including
suppressed duplicate writes. It is not a count of new database rows. The event
panel labels its count “stored events” and shows the endpoint and fetch time
that produced it.

Each metrics sample's `*_total` fields are **window counts** and reset on the
next sample. The dashboard combines samples inside a shared wall-clock window
as `sum(totals) / sum(window_seconds)`. It never sums historical rates or
averages unequal windows as if they were lifetime totals.

### Replica / read endpoint

- With no `READ_DATABASE_URL`, the panel says **not configured / not
  applicable** and makes no lag claim. A Multi-AZ standby is not a readable
  endpoint.
- The role comes from `pg_is_in_recovery()`. A reachable endpoint that is not
  in recovery is labelled as a primary, not as a replica.
- Event reads use the selected endpoint. If the replica is selected and fails,
  the dashboard shows the failure; it does **not** silently read the writer.
  The sidebar has an explicit, off-by-default fallback. A fallback result is
  labelled `writer (EXPLICIT FALLBACK: replica unavailable)`.
- Approximate WAL byte backlog is shown only when the writer is a primary, the
  reader is in recovery, and both expose compatible timeline identifiers and
  LSNs. Permission, role, missing-LSN and timeline-change states remain
  unavailable rather than being guessed.
- Time since `pg_last_xact_replay_timestamp()` is labelled **replay age**. It
  is not reliable lag on an idle system.
- Actual time-to-visibility is measured with acknowledged probe events in
  P3-06; this dashboard does not infer it from WAL samples.

### Failure handling

The writer database, read database and metrics files are loaded independently.
A failure in one panel does not stop the others from rendering. Query filters
are parameterized, recent rows/buckets/worker rows are bounded, and the full
events table is never transferred to pandas.

## Metrics files and AWS workers

The repository has no remote metrics transport. For AWS workers, the operator
must copy or synchronize the worker JSONL files to a local directory and point
`METRICS_GLOB` at them. This dashboard does not use SSH, S3 or any cloud API.
File mtimes are shown as a freshness hint, not as proof that a remote worker is
alive.

## Tests

Unit tests (no database required):

```bash
PYTHONPATH=app:. python -m pytest dashboard/tests -m 'not integration'
```

Integration tests against a disposable database:

```bash
export TEST_DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic_test
PYTHONPATH=app:. python -m pytest dashboard/tests -m integration
```

Full dashboard suite:

```bash
TEST_DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic_test \
  PYTHONPATH=app:. python -m pytest dashboard/tests
```

The integration tests cover event filters, recent/bucket bounds, read-only
transactions, statement timeouts, primary-role observation, absent replicas,
a reader that is not in recovery, and an unreachable reader. Unit/AppTest
coverage includes healthy/stale/stopped/unknown workers, malformed/partial
JSONL, interval resets, repeated reads, missing data, database-down states and
replica-not-configured states.

## Limitations

- Local dashboard only; there is no authentication, TLS termination or
  deployment configuration here.
- No AWS access, no remote metrics collection and no actual AWS replica is
  exercised by this phase.
- The dashboard is not a monitoring system: it reads explicit local files and
  short-lived database connections on each refresh.
- Query performance against 300,000 rows (P3-07) is not measured here.
- WAL byte backlog is an observation, not an end-to-end replication-lag SLO.
