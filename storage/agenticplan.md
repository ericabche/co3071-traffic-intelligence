# Person 3 — agentic development plan

## 1. Purpose and execution rules

Implement the storage, monitoring, and replication part of Traffic Intelligence:
PostgreSQL schema, an idempotent worker sink, a local dashboard, and reproducible
storage/failover evidence for the report. This is an implementation specification,
not a claim that any of these components already exists.

For each implementation session:

1. Read this file, `storage/README.md`, the relevant source files, and `git status`.
   Preserve existing changes, including changes made by other people or agents.
2. Take the first uncompleted task whose dependencies and coordination gates are
   satisfied. Do not treat a proposed change to another person's code as approval.
3. Implement one cohesive task, add its tests, and run the stated checks.
4. Update this plan's task checkboxes only after acceptance checks pass. Record
   changed files, commands/results, unresolved issues, and the next task in the
   execution log at the end. Do not invent experiment results.
5. Stop at a blocked ownership or AWS gate; continue independent local work instead
   of silently expanding scope. Do not commit or deploy unless explicitly asked.

All paths below are relative to the repository root. Shell commands run from the
root unless explicitly labelled **from `app/`**. The root README currently shows
application-relative paths even though the Python modules actually live in `app/`.

### Authority

- `app/events/schema.py`: field contract, `EVENT_TYPES`, and `SEVERITIES`.
- `storage/README.md`: Person 3's requirements, including targetless conflict
  handling and one reconnect/retry per `write()` call.
- `app/worker/main.py`: actual sink invocation and Kafka offset commit ordering.
- `app/metrics/emit.py`: actual metrics format; inspect code rather than assuming
  that fields named `*_total` are lifetime totals.
- This plan: implementation order, proposed new modules, verification, and gates.

If those sources change, reconcile the plan before implementing affected tasks.

## 2. Current repository assessment

| Area | Current state | Consequence |
| --- | --- | --- |
| `storage/` | README only | Create the SQL schema and experiment tooling. |
| `app/worker/sink.py` | Working `InMemorySink`; `PostgresSink` raises `NotImplementedError` | Implement PostgreSQL without breaking memory-only development. |
| `app/worker/main.py` | Imports and constructs `InMemorySink` directly | Coordinate a factory import and constructor substitution. |
| `app/config.py`, `app/.env.example` | No database settings | Add the writer DSN through the existing env-based pattern. |
| `app/requirements.txt` | Only `confluent-kafka==2.5.3` | Add psycopg 3; add a separate test dependency file. |
| `docker-compose.yml` | One Kafka service | Add local PostgreSQL without altering Kafka behavior. |
| `dashboard/`, `docs/`, `infra/` | README placeholders | Dashboard is greenfield; AWS depends on Person 1. |
| Tests | None | Establish unit and real-Postgres integration coverage. |
| Metrics | Local JSONL output or stdout; no remote aggregation | Dashboard needs explicitly supplied metrics files. |

### Findings that must not be papered over

1. The sink stub suggests `ON CONFLICT (event_id)`. The storage README supersedes
   that detail: use **`ON CONFLICT DO NOTHING` with no conflict target**, because
   both `event_id` and `(camera_id, sequence)` are unique.
2. `processing.validate()` checks camera presence, severity, and confidence, but
   **does not check `event_type`**, contrary to the README's parity claim. Ask
   Person 2 for the small validation change in gate G1 below. Do not weaken SQL
   constraints to match this bug. Existing validation also is not a complete
   UUID/timestamp/type validator; do not undertake a broad validator rewrite.
3. One reconnect followed by one insert retry can survive a short interruption,
   but **cannot guarantee a worker survives a multi-second/minute RDS failover**.
   The worker currently lets sink exceptions terminate its loop. Gate G3 defines
   the required decision; never claim uninterrupted worker recovery without it.
4. Every new `EventGenerator` starts each camera's sequence at 1. Restarting the
   producer against an existing database causes legitimate new IDs to collide
   with `(camera_id, sequence)`. Use one producer per isolated run and a fresh,
   explicitly disposable run database. A new Kafka topic/group alone does not
   isolate the database. A permanent sequence/namespace change belongs to Person 2.
5. The generator's seed does not fix UUIDs or wall-clock timestamps, and the
   production entry point does not expose a seed. For exact reproducibility,
   capture/replay a fixed event corpus rather than assuming seeded IDs match.
6. JSONL `*_total` counters reset each sample. `close()` does not flush remaining
   counters, and `kill -9` cannot emit shutdown totals. Database reconciliation
   and an expected-event manifest, not metrics sums alone, establish no loss.

## 3. Ownership, scope, and coordination gates

### File ownership

| Work | Person 3 may implement | Coordination required |
| --- | --- | --- |
| Schema and sink | `storage/schema.sql`, `app/worker/sink.py` | Keep the `TrafficEvent` interface unchanged. |
| Tests | `app/tests/`, `app/requirements-dev.txt` | Do not replace Person 2's future tests. |
| Dashboard | `dashboard/` | Read existing metrics; do not redesign emission. |
| Experiments/report | `storage/scripts/`, `storage/experiments.md`, `docs/storage-replication.md`, `results/` | Share storage evidence with other experiment owners. |
| Wiring | `app/config.py`, `app/.env.example`, `app/requirements.txt`, `app/worker/main.py` | G1: agree on a small patch with Person 2. |
| Local services | `docker-compose.yml` | G1: notify/coordinate with both other people. Preserve Kafka. |
| Cloud | No Terraform or AWS mutations in baseline work | G2: Person 1 provisions and authorizes experiments. |

Out of scope: Kafka transactions, real CCTV/AI, changing delivery strategy
semantics, batching sink commits, deploying a web service, adding a large
observability stack, and automatic RDS promotion/failover orchestration.

### Gates and decisions

- **G1 — shared files:** agree on the factory import/substitution, `DATABASE_URL`,
  psycopg dependency, PostgreSQL Compose service, and the missing `event_type`
  validation. The worker change is an import plus constructor replacement, not
  literally one changed line. Do not move either Kafka commit point.
- **G2 — AWS handoff:** Person 1 supplies PostgreSQL version, writer endpoint/DSN,
  TLS requirements/CA, network access, database/schema bootstrap arrangement,
  least-privilege worker/dashboard credentials, topology, and approved failover
  mechanism. Confirm **Multi-AZ standby versus actual readable replica**, and who
  is authorized to trigger a failover. Obtain monitoring permissions if needed.
- **G3 — sustained outage behavior:** baseline `PostgresSink.write()` makes at
  most two insert attempts with one reconnect, then raises. For the acceptance
  requirement “the same worker survives the outage,” propose a separate,
  Person-2-approved recovery patch: retain the same pending event and retry only
  transient storage failures without processing another message or advancing any
  further offset. Post-write strategies leave the pending message uncommitted;
  `at_most_once` has already committed it by design. Proposed policy for approval:
  0.5s exponential backoff capped at 5s, a 120s overall recovery budget, and
  interruptible waits for SIGTERM. Bound connection/statement/transport waits so
  a blocked database call cannot defeat that budget. Account for
  `max.poll.interval.ms` (currently 300 seconds); exit visibly on exhaustion.
  Do not implement infinite retries or silently extend the sink contract.
  Until agreed and tested, mark
  sustained worker recovery **blocked**, not passed. An external probe can still
  measure storage availability; it is not proof of worker survival.

Baseline technical choices: PostgreSQL 16 locally unless G2 requires parity with
another supported RDS major; psycopg 3 (`psycopg[binary]`); pytest; Streamlit plus
pandas for a local-only dashboard. Resolve compatible versions during setup and
pin the versions actually tested. Do not add an ORM or connection pool to the
single-threaded worker.

## 4. Data and sink specification

### Schema: `events`

Use these ten columns; do not add a run ID or change the shared dataclass:

| Column | PostgreSQL definition |
| --- | --- |
| `event_id` | `uuid PRIMARY KEY` |
| `camera_id` | `text NOT NULL` |
| `sequence` | `bigint NOT NULL` |
| `event_type` | `text NOT NULL` |
| `severity` | `text NOT NULL` |
| `detected_at` | `timestamptz NOT NULL` |
| `confidence` | `double precision NOT NULL` |
| `location` | `jsonb NOT NULL DEFAULT '{}'::jsonb` |
| `processed_at` | `timestamptz NULL` |
| `processed_by` | `text NULL` |

Required named constraints:

- Primary key on `event_id` already supplies uniqueness; do not create a second
  redundant unique index on that column.
- `UNIQUE (camera_id, sequence)`.
- `CHECK (event_type IN ('accident', 'overspeeding', 'no_helmet', 'wrong_way', 'illegal_stop'))`.
- `CHECK (severity IN ('low', 'medium', 'high', 'critical'))`.
- Confidence is between 0.0 and 1.0, inclusive.
- Reject an empty `camera_id`, matching current worker validation. Do not invent
  additional sequence/location restrictions without changing the shared contract.

Add B-tree indexes on `(detected_at)`, `(event_type, severity)`, and
`(processed_by)`. The camera/sequence unique index also supports gap queries.
Make initial bootstrap repeatable (`IF NOT EXISTS` where appropriate), without
dropping data. Document that bootstrap idempotence is **not** schema migration:
an existing incompatible table needs an explicit reviewed migration, not silent
success. The worker must not create or migrate tables on startup.

### `PostgresSink` and `build_sink()`

- Keep `write(event: TrafficEvent) -> bool`, `close() -> None`, `.written`, and
  `.duplicates`. Add the two counter annotations to `Sink(Protocol)` as well.
- Constructor: initialize counters, lock/lifecycle state, and a real connection;
  fail immediately on unusable credentials, endpoint, or missing schema. Verify
  expected columns and insert privilege without inserting a fake event. Respect
  DSN TLS settings; use a documented bounded connection timeout (default 5s if
  absent). Never print a password or full DSN.
- Insert all ten explicitly named columns with bound parameters. Use timestamp
  casts `%s::timestamptz`, appropriate UUID adaptation/casting, and
  `psycopg.types.json.Jsonb(event.location)`. No SQL interpolation of event values.
- Use `INSERT ... ON CONFLICT DO NOTHING`, without a target and without updates.
  A duplicate must not overwrite the first row's `processed_at`/`processed_by`.
- Commit **one event per transaction**. One suitable implementation is an
  autocommit connection with an explicit `connection.transaction()` per write.
  Capture `cursor.rowcount == 1`, but return/update counters only after the
  transaction context exits successfully, including its commit.
- Successful insertion: return `True`, increment `written` once. Successful
  conflict suppression on either key: return `False`, increment `duplicates`
  once. An unsuccessful call increments neither.
- Catch `psycopg.OperationalError` around the entire transaction, including
  commit. Discard the failed connection, reconnect using the original endpoint
  (allowing DNS to resolve a new writer), and retry the **same event** once. If
  reconnect or the retry fails, propagate the failure. Leave connection state
  safe for cleanup or a later caller-initiated attempt.
- Do not retry or count constraint/data/programming errors as duplicates. Roll
  back failed transactions through the transaction context. `ON CONFLICT` does
  not absorb `CHECK`, type, or `NOT NULL` errors.
- `close()` is safe twice and during failed-connection cleanup. A write after
  explicit close raises a clear lifecycle error; it must not reopen the sink.
- Protect connection access and counters consistently with the existing lock
  pattern; no connection sharing between worker processes.
- `build_sink()` reads `config.DATABASE_URL`: blank/unset means `InMemorySink`,
  set means `PostgresSink`. A configured but broken database must fail startup,
  **never silently fall back to memory**. Keep memory-only import/use possible
  when psycopg is unavailable, for example by importing it in the database path.

**Ambiguous commit caveat:** a connection can fail after PostgreSQL commits but
before the client sees success. The retry then returns `False` for the existing
row. Exactly-once row effects remain correct, but process counters are observed
outcomes, not a perfect audit of physical inserts. Document this and reconcile
against stored IDs. `duplicates` also includes camera/sequence collisions, not
only repeated event IDs.

## 5. Ordered implementation tasks

Dependency order: P3-01 local setup → P3-02 schema → P3-03 sink → finish P3-01
factory wiring. Then P3-04 dashboard and P3-05 local experiments can proceed
independently. P3-06 adds approved cloud evidence; P3-07 assembles performance
results and handoff. A gate on one branch must not block unrelated local tasks.

### P3-01 — local database and shared wiring

**Depends on:** G1 for shared-file edits; schema/sink work can be prepared first.

- [x] Add a pinned PostgreSQL image/service, host port 5432, named data volume,
  and `pg_isready` healthcheck to root `docker-compose.yml`. Local development
  defaults: database/user `traffic`/`postgres`, password `traffic`. These are
  local examples, not AWS credentials. Leave the Kafka service unchanged.
- [x] Document manual schema bootstrap; do not rely exclusively on init-volume
  hooks, which do not rerun against an existing volume.
- [x] Add `DATABASE_URL` to `app/config.py` with an empty default and to
  `app/.env.example` with the local example commented out so memory mode remains
  the default. `.env` is not currently auto-loaded; document explicit shell
  exports rather than implying otherwise.
- [x] Add psycopg to app runtime requirements, pytest to
  `app/requirements-dev.txt`, and pin tested versions. Keep dashboard packages
  out of worker runtime requirements.
- [x] Once P3-03 supplies the factory, change the worker import to `build_sink`
  and replace `sink = InMemorySink()` with `sink = build_sink()`.
- [x] Coordinate Person 2's `EVENT_TYPES` validation check and its regression
  test. Record completion or the unresolved G1 blocker.

**Acceptance:** `docker compose config --quiet` succeeds; Kafka still starts;
Postgres becomes healthy; no-DSN construction stays in memory; a valid DSN
selects PostgreSQL; an invalid DSN fails clearly without exposing credentials.

### P3-02 — schema and contract tests

**Depends on:** PostgreSQL service or an explicitly supplied disposable database.

- [x] Implement `storage/schema.sql` exactly as specified above.
- [x] Create `app/tests/conftest.py` and `app/tests/test_storage_schema.py`.
  Use an explicit `TEST_DATABASE_URL` for a disposable database, never default
  to `DATABASE_URL`. Guard database cleanup; use unique test UUIDs/cameras and
  delete only test-owned rows. Never truncate/drop a shared or production table.
- [x] Test repeat application preserves existing rows, required columns/types,
  nullability, both unique keys, all three secondary indexes, both enum checks,
  empty-camera rejection, and confidence boundaries/out-of-range rejection.
- [x] Test enum constraints against the authoritative Python tuples so future
  contract drift fails visibly. Accept null processing fields and default `{}`.

**Acceptance:** apply schema twice with `ON_ERROR_STOP`; integration tests pass
against real PostgreSQL, and invalid rows are rejected for the intended reason.

### P3-03 — sink, factory, and resilience tests

**Depends on:** P3-02 for round trips; P3-01 approval for worker wiring.

- [x] Implement `PostgresSink`, update its stale stub documentation, extend the
  protocol counters, and add `build_sink()` without changing `InMemorySink`'s
  semantics.
- [x] Add `app/tests/test_postgres_sink.py` and
  `app/tests/test_sink_factory.py`. Separate fake-connection unit tests from
  real-database tests using an `integration` pytest marker registered in
  `app/tests/conftest.py` (so root-level test invocations also recognize it).
- [x] Verify these cases:
  - All ten fields round-trip, including a non-UTC offset timestamp and JSON
    location. Compare timestamps as timezone-aware instants, not ISO spelling.
  - Empty location and null processing fields are handled correctly.
  - Same event twice gives `True`, then `False`; one row; counters `1/1`.
  - A different UUID with the same camera/sequence is suppressed, with the first
    row untouched; a conflicting payload never updates a stored row.
  - Separate sink instances share deduplication. Concurrent independent
    connections racing on the same key insert exactly one row.
  - A new connection sees each successful write immediately (per-event commit).
  - Constructor fails on a bad DSN/missing table; no fallback to memory.
  - One operational failure reconnects/retries once; a second is propagated.
    Test failures both during execution and during commit, plus reconnect failure.
  - Simulated lost commit acknowledgment followed by conflict leaves one row;
    counters follow the observed retry result rather than double-counting.
  - Constraint/programming errors are not retried or treated as duplicates;
    a later valid write is not left in an aborted transaction.
  - Failed writes do not change counters; `close()` twice is safe; write after
    explicit close fails. Factory selection covers unset, blank, valid, and
    invalid database configuration.
- [x] Add a worker smoke check with Person 2: the factory-created sink supports
  shutdown logging; storage failure prevents post-write offset commit under
  `at_least_once` and `effectively_once`. Preserve the intentional pre-write
  commit for `at_most_once`.

**Acceptance:** unit and database tests pass; database rowcount determines the
return value; a worker stores real processed events and shuts down cleanly.

### P3-04 — dashboard data layer and UI

**Depends on:** P3-02/P3-03; actual replica panels additionally need G2.

Create a small local Streamlit app with these boundaries:

| Proposed file | Responsibility |
| --- | --- |
| `dashboard/__init__.py` | Importable package for tests. |
| `dashboard/app.py` | Layout, controls, refresh, and error display only. |
| `dashboard/data.py` | Parameterized, bounded event/count queries. |
| `dashboard/metrics_reader.py` | JSONL parsing, worker health, sample aggregation. |
| `dashboard/replica.py` | Endpoint role and replication observations. |
| `dashboard/requirements.txt` | Tested/pinned Streamlit, pandas, psycopg dependencies. |
| `dashboard/tests/` | Pure transformation, query, and failure-state tests. |
| `dashboard/README.md` | Installation, configuration, startup, limitations. |

- [x] Configure `DATABASE_URL`, optional `READ_DATABASE_URL`, explicit
  `METRICS_GLOB`, `METRICS_INTERVAL_SECONDS` (default 2, matching the workers),
  and `DASHBOARD_REFRESH_SECONDS` (default 2). Only expand the supplied metrics
  path/glob; do not scan the whole filesystem. Resolve env settings at the
  dashboard boundary instead of importing unrelated worker configuration/strategy
  validation.
- [x] Use least-privilege read-only credentials, read-only transactions, bounded
  connection/query timeouts, short-lived or safely reused connections, and a
  short cache TTL no greater than the refresh interval. Do not show raw DSNs.
- [x] Worker panel: last seen, state, processed rate, suppressed-duplicate rate,
  strategy, and currently assigned partitions. Track assign/revoke records;
  don't accumulate every historical partition as currently owned.
- [x] Health derives from recent metrics, **not historical `processed_by` rows**.
  Use the configured sample interval, with a stale threshold of
  `max(3 * interval, 5 seconds)`. Distinguish active, stopped, stale/no heartbeat,
  and unknown. A stale file does not prove a crash. Filter to the selected run;
  label source-file freshness/transport limitations.
- [x] Parse append-only JSONL defensively: tolerate blank/malformed/partial
  lines, surface a warning count, and avoid double-counting on repeated reads.
  Handle missing optional fields and empty/missing files. `*_total` is a
  **window count**; use it as such. Compute combined rates over a shared time
  window, not by summing every historical rate or averaging unequal windows.
- [x] Event panel: total stored events, type/severity breakdown, bounded
  detected-time buckets, worker contribution, and a limited recent-events table
  (e.g. latest 100). All filters parameterized; no full-table transfer to pandas.
  Label `processed` as handled attempts, including suppressed conflicts, rather
  than new database rows. Show whether counts came from writer or replica and
  when they were fetched.
- [x] Replica panel: writer/reader reachability and `pg_is_in_recovery()` role.
  A Multi-AZ standby is not a readable endpoint; with no reader DSN show
  **not configured / not applicable**, never green “zero lag.”
- [x] When supported/authorized, sample writer WAL LSN and replica replay LSN
  and calculate approximate byte backlog on compatible timelines. Show sample
  times and mark unavailable during role/timeline changes or permission errors.
  Time since `pg_last_xact_replay_timestamp()` is replay age, **not reliable lag
  on an idle system**; label it accordingly and preserve null/unknown states.
  Actual time-to-visibility is measured with acknowledged probe events in P3-06.
- [x] Keep event reads on the selected read endpoint; do not silently replace a
  failed replica with writer reads. Any explicit user-selected fallback must be
  labelled. Handle a down DB, missing metrics, and absent replica independently.
- [x] Implement timed refresh using the chosen pinned Streamlit version's
  supported mechanism, not an unbounded busy loop. Test freshness and stale UI.
- [x] For AWS workers, document how the operator supplies/synchronizes JSONL
  files locally. The repository currently has no metrics transport; do not
  assume EC2 files are visible or add unapproved SSH/cloud access.

**Acceptance:** synthetic metrics cover healthy/stale/stopped/unknown workers,
partial JSONL, interval resets, and refresh without duplicate accumulation.
DB-backed tests cover query filters, replica absence/failure, and query timeouts.
The dashboard remains usable if any single data source is unavailable.

### P3-05 — reconciliation and local failure rehearsal

**Depends on:** P3-03; sustained-worker recovery additionally depends on G3.

- [x] Create `storage/experiments.md` with exact local commands, prerequisites,
  run isolation, expected outputs, cleanup, and explicit destructive-operation
  warnings. Raw data goes under `runs/<run-id>/`; final evidence under `results/`.
- [x] Add `storage/scripts/capture_expected.py`: after the producer stops, read
  the run's Kafka topic using an independent audit consumer, snapshot partition
  end offsets, and export expected event IDs, camera/sequence, and severity.
  Never join or change offsets for the worker group. Bound the audit to the
  captured ends and fail visibly on timeout/incomplete capture. Require a fresh
  run topic whose records have not expired; record low/high watermarks. This
  establishes the input present in Kafka, not events that failed before delivery.
- [x] Add `storage/scripts/analyze_storage.py`: compare that expected manifest
  with stored rows and export Kafka-confirmed expected IDs, missing IDs,
  unexpected IDs, critical-event loss, and camera sequence gaps. A gap query
  alone misses leading/trailing loss; `count(*) == count(distinct event_id)`
  alone proves uniqueness, **not** completeness.
- [x] Run isolated `at_least_once`, `effectively_once`, and `at_most_once` trials
  with one producer, two workers, a four-partition topic, and nonzero processing
  cost. Use unique topics/groups and separate disposable run databases. Record
  settings and verify actual producer delivery rate before interpreting results.
- [x] Capture a baseline, issue `kill -9` against one explicitly identified test
  worker PID, let the survivor drain the topic, then reconcile expected IDs.
  Pair row evidence with `duplicates_suppressed` and the existing
  `app/scripts/analyze_recovery.py`; do not rewrite Person 2's analyzer.
- [x] Repeat trials (at least three for reported summaries). Random crashes may
  not hit the narrow write-before-offset-commit window: demonstrate deterministic
  replay in tests rather than fabricating a positive duplicate count. Likewise,
  do not promise every random `at_most_once` kill loses an event.
- [x] Rehearse `docker compose restart postgres` with active traffic. Record
  whether the original worker survives, stops, or is restarted externally. The
  baseline one-retry path may exhaust; that is a finding/G3 blocker, not a pass.
- [ ] If G3 is approved, test the separate recovery patch and repeat the outage:
  same worker resumes, no failed-event offset is prematurely committed, and
  post-drain reconciliation finds no missing expected IDs for the post-write
  commit strategies. Test deadline exhaustion explicitly as well.

**Acceptance:** exact replay creates no extra rows; at-least/effectively-once
completed crash trials contain every expected valid ID after draining; failure
outcomes and metric gaps are honestly recorded. Both post-write strategies use
the same idempotent table, so they do not produce different duplicate-row counts.

### P3-06 — failover probe and AWS experiment

**Depends on:** P3-03/P3-05; real AWS work is blocked until G2 approval.

- [x] Add `storage/scripts/probe_storage.py` using the same `PostgresSink`, with
  configurable interval/duration, a unique run/probe camera namespace, and JSONL
  outcomes. Reuse the same event ID/sequence while an event is pending. Keep probe
  rows explicitly identifiable and exclude them from application-loss/performance
  comparisons, or use a dedicated approved probe database.
- [x] Record acknowledged write outcomes and read-replica visibility for each
  probe ID. Record UTC timestamps for cross-system correlation and monotonic
  durations within the probe process. `processed_at` is set before persistence
  and is not a database commit timestamp.
- [x] The probe may call the sink again after a failed call, at a bounded
  interval and overall deadline. This is explicit **probe-level retry**, not a
  change to the sink's one-retry contract or proof that the worker retries.
- [x] Define the raw record contract: `run_id`, UTC `ts`, `kind`, probe event ID,
  monotonic elapsed time, success/error category, and relevant role/lag samples.
  Record action markers for failover request and any observed AWS event. Redact
  credentials from metadata/errors; retain timeout/no-recovery outcomes.
- [x] Rehearse probe loss/recovery with local PostgreSQL restart first. With no
  reader, replica visibility is unavailable; local restart is not replicated
  database failover and must be labelled as a rehearsal.
- [ ] With Person 1, run steady load, capture a baseline, record the authorized
  failover request, trigger the **agreed** action, and observe writer and actual
  reader endpoints through recovery. Never promote a read replica or run a
  destructive/cost-incurring AWS command merely because the plan mentions it.
- [ ] Keep topology changes explicit: Multi-AZ writer failover and read-replica
  promotion are different experiments. Promotion may require a new writer
  endpoint/configuration and does not prove reconnection to an unchanged DSN.
- [ ] Measure and report separately:
  - Request-to-first-successful-write on the writer endpoint.
  - Last-success-to-next-success write gap; state probe interval/resolution.
  - Per-event replica visibility delay from writer acknowledgment to first
    successful reader lookup, including polling uncertainty and any unavailable
    samples. Client acknowledgment delay can make an already-visible row appear
    immediately; this is an observed bound, not exact internal replication lag.
  - Replica backlog/catch-up observations, role changes, and timeouts.
  - Worker identity/restarts and final expected-ID reconciliation.
- [ ] Distinguish measured storage availability from end-to-end worker recovery.
  Compare with AWS event times where available; a request timestamp is not proof
  of the exact instant database unavailability began.

**Acceptance:** raw evidence supports every published duration; actual topology
and authorization are recorded. AWS access/topology missing means **blocked**,
not simulated success. No readable replica means no claimed read-replica result.

### P3-07 — performance, report, and handoff

**Depends on:** P3-04/P3-05; cloud conclusions depend on P3-06.

- [x] Load at least 300,000 valid, uniquely keyed events into a disposable
  performance database; run `ANALYZE`. Keep this fixture separate from loss trials.
- [x] Benchmark every dashboard query uncached, then with normal dashboard
  caching, and under active ingestion. Record hardware, DB version/topology,
  row count, filters, and client wall-clock timings. Collect enough repetitions
  to report p50/p95 (at least 20 per query/scenario).
- [x] Target p95 below one second per dashboard query on the documented local
  dataset. If unmet, inspect `EXPLAIN (ANALYZE, BUFFERS)` and tune bounded queries
  or justified indexes; never hide a slow query behind cache-only measurements.
- [x] Write `docs/storage-replication.md`: architecture/data path, schema and
  indexes, sink transaction/retry behavior, exactly-once-effect limitation,
  experiments, results, reproduction commands, and unresolved blockers.
- [x] Save sanitized final tables/plots and a run manifest under
  `results/storage/`. Include commit/version identifiers, strategy, rates,
  partitions/workers, processing cost, metrics interval, DB topology, run IDs,
  and trial count. Keep raw JSONL in ignored `runs/`, not in the report directory.
- [x] Update `docs/README.md` to link the storage report section and the dashboard
  README to link setup/experiments. Coordinate edits to shared docs.
- [ ] Give Person 2 storage/reconciliation numbers for scaling/failure recovery,
  and give Person 1 observed endpoint/failover behavior. Do not author unsupported
  conclusions for their experiments. (Person 2 numbers are documented in the
  report/handoff; Person 1 has no AWS observations because G2 is blocked.)

**Acceptance:** a new agent can reproduce local setup/tests/dashboard from the
docs; all reported numbers trace to retained evidence; AWS-dependent work is
clearly complete or blocked, never silently omitted.

## 6. Setup and verification command contract

These commands describe the expected interface **after the tasks create the
referenced files**. Implementers must verify/update them rather than presenting
them as commands that already work in the current scaffold.

### Local setup — from repository root

```bash
python3 -m venv app/.venv
source app/.venv/bin/activate
python -m pip install -r app/requirements.txt -r app/requirements-dev.txt
docker compose config --quiet
docker compose up -d kafka postgres
bash app/scripts/create_topic.sh traffic-events 4
export DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f storage/schema.sql
```

Use a host `psql` client, or document an equivalent `docker compose exec -T
postgres psql ...` command if the client is not installed. Never use `down -v`
as routine setup; deleting a volume destroys data.

### Test database and tests — from repository root

```bash
docker compose exec -T postgres createdb -U postgres traffic_test
export TEST_DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic_test
PYTHONPATH=app python -m pytest app/tests -m 'not integration'
PYTHONPATH=app python -m pytest app/tests -m integration
python -m pip install -r dashboard/requirements.txt
PYTHONPATH=app:. python -m pytest app/tests dashboard/tests
```

Create `traffic_test` only once; if it exists, verify that it is disposable rather
than dropping it. Integration tests without `TEST_DATABASE_URL` should skip with
an explicit reason; a reported integration pass must include an actual database
run and no unexplained skips. Tests needing PostgreSQL should bootstrap their
test database schema without modifying the application database.

### Workers and producer — separate terminals, each from `app/`

```bash
export DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic
export COMMIT_STRATEGY=effectively_once
WORKER_ID=worker-1 python -m worker.main
```

Run the second worker with `WORKER_ID=worker-2`, and the producer with
`python -m producer.main`. For recorded runs, create the run directory first and
give each process its own `METRICS_PATH`; use `METRICS_INTERVAL_SECONDS=0.5` for
recovery experiments. Use absolute paths or `../runs/<run-id>/worker-1.jsonl`
from `app/` so raw logs land in the ignored root `runs/` directory, not alongside
source modules. These smoke commands are not a substitute for isolated
experiment topics/groups/databases or the expected-ID manifest.

### Dashboard — from repository root

```bash
export DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic
export METRICS_GLOB="$PWD/runs/<run-id>/worker-*.jsonl"
PYTHONPATH=. python -m streamlit run dashboard/app.py --server.address 127.0.0.1
```

Replace `<run-id>` with a real recorded run; add `READ_DATABASE_URL` only for a
real readable endpoint. Keep the dashboard bound locally by default. Do not put
AWS credentials or DSNs into committed shell snippets, screenshots, or results.

## 7. Completion checklist

- [x] Schema mirrors the ten-field contract and enforces both unique keys.
- [x] Sink returns actual committed insert/conflict outcomes, exposes counters,
  closes idempotently, and implements the tested one-retry operational path.
- [x] Factory/config/dependencies/worker/Compose wiring is approved and complete;
  memory fallback works only when the database is intentionally unconfigured.
- [x] Unit tests and real-PostgreSQL integration tests pass, with commands recorded.
- [x] Two-worker crash tests reconcile expected IDs, not just distinct row counts.
- [x] Sustained-worker recovery has an approved/tested solution or an explicit G3
  blocker. A successful probe alone does not complete this checkbox. (Explicit G3
  blocker: original workers exited after the local PostgreSQL restart; no
  sustained-recovery solution is claimed.)
- [x] Dashboard accurately shows worker freshness, stored-event counts, and
  real/absent/unavailable replica state, with tested failure handling.
- [x] Dashboard query p95 meets the documented subsecond target or a measured
  limitation and follow-up are recorded.
- [x] AWS failover/replica evidence exists, or G2-dependent requirements are clearly
  marked blocked; no local-only experiment is labelled an AWS result.
- [x] Final report/assets are reproducible and sanitized; raw outputs and secrets
  remain ignored. Review `git diff --check`, `git diff`, and `git status`.

## 8. Execution log — append after each task

```text
Task / date:
Status: completed | partial | blocked
Files changed:
Checks run and results (include skips/failures):
Coordination/approvals:
Evidence paths:
Open issues:
Next task:
```

Initial status: plan prepared from the current repository; implementation tasks
above remain unchecked. G1, G2, and G3 require explicit coordination.

### 2026-11-04 — P3-02 complete; P3-03 storage core complete (task still partial)

```text
Task / date: P3-02 and Person 3-owned portions of P3-03 / 2026-11-04
Status: partial
Files changed:
  storage/schema.sql (new)
  app/worker/sink.py (PostgresSink, build_sink, protocol counters)
  app/tests/conftest.py (new)
  app/tests/test_storage_schema.py (new)
  app/tests/test_postgres_sink.py (new)
  app/tests/test_sink_factory.py (new)
  app/requirements-dev.txt (new; pytest==9.2.0, psycopg[binary]==3.3.7)
Checks run and results:
  PYTHONPATH=app app/.venv/bin/python -m pytest app/tests -m 'not integration'
    -> 18 passed, 20 deselected
  TEST_DATABASE_URL=postgresql://traffic_test:traffic@localhost:5432/traffic_test_p3 \
    PYTHONPATH=app app/.venv/bin/python -m pytest app/tests -m integration
    -> 20 passed, 18 deselected
  Same TEST_DATABASE_URL, full suite -> 38 passed (repeated 5 times)
  PYTHONPATH=app app/.venv/bin/python -m pytest app/tests (no TEST_DATABASE_URL)
    -> 18 passed, 20 skipped with the explicit disposable-database reason
  psql on a fresh disposable database with ON_ERROR_STOP, applying
    storage/schema.sql twice -> exit 0 both times; only expected
    "already exists, skipping" NOTICEs
  python -m compileall app/tests app/worker/sink.py -> ok
  git diff --check -> clean
Coordination/approvals:
  G1 still pending. Exact shared changes required before worker/production use:
  - app/config.py: add DATABASE_URL = os.getenv("DATABASE_URL", "").
  - app/.env.example: add the commented local example; keep memory the default.
  - app/requirements.txt: add psycopg[binary]==3.3.7; then drop the temporary
    duplicate from app/requirements-dev.txt.
  - app/worker/main.py: import build_sink and replace InMemorySink() with
    build_sink(); do not move either Kafka commit point.
  - docker-compose.yml: add pinned PostgreSQL 16 service, port 5432, named
    volume, pg_isready healthcheck; leave Kafka unchanged.
  - Person 2: add event_type validation and its regression test (G1).
  - Person 2: worker smoke check for shutdown counters and storage-failure
    offset behavior under at_least_once/effectively_once; preserve the
    intentional at_most_once pre-write commit.
  G3 sustained-outage policy remains unapproved and unimplemented.
Evidence paths:
  Tests: app/tests/
  Handoff summary for the next prompt: storage/agentdump.md
  Disposable local integration database used for the runs above:
  traffic_test_p3 on PostgreSQL 16.13 (not committed; no application or
  production database touched)
Open issues:
  - P3-03 worker smoke check (last bullet) is blocked on G1/Person 2.
  - P3-01 factory/config/Compose/worker wiring is not started; build_sink
    reads DATABASE_URL through getattr until config.py is approved.
  - Baseline sink has one reconnect/retry; multi-second RDS failover survival
    remains blocked on G3, not claimed.
Next task:
  G1-approved P3-01 shared wiring (prompt 2), then the P3-03 worker smoke check.
```

### 2026-11-04 — P3-01 shared wiring and final P3-03 smoke check complete

```text
Task / date: P3-01 shared wiring + final P3-03 worker smoke check / 2026-11-04
Status: completed
Files changed:
  docker-compose.yml (pinned postgres:16.13-alpine service, port 5432, named
    postgres_data volume, pg_isready healthcheck; Kafka service unchanged)
  app/config.py (DATABASE_URL, blank default)
  app/.env.example (commented local DSN; explicit note that .env is not
    auto-loaded)
  app/requirements.txt (psycopg[binary]==3.3.7)
  app/requirements-dev.txt (removed temporary psycopg duplicate; pytest==9.2.0)
  app/worker/main.py (build_sink import/construction; commit points unchanged)
  app/worker/processing.py (EVENT_TYPES validation)
  app/tests/test_processing_validation.py (new regression test)
  storage/README.md (manual bootstrap/repeatability note; wiring status)
  storage/agenticplan.md (checkboxes and this entry)
  storage/agentdump.md (Prompt 3 handoff)
Checks run and results:
  docker compose config --quiet -> exit 0
  docker compose up -d postgres kafka -> both containers healthy; Kafka
    behavior unchanged
  psql ... -v ON_ERROR_STOP=1 -f storage/schema.sql, applied twice to a fresh
    PostgreSQL 16.13 Compose database -> exit 0 both times; only expected
    "already exists, skipping" NOTICEs
  PYTHONPATH=app app/.venv/bin/python -m pytest app/tests -m 'not integration'
    -> 24 passed, 20 deselected
  TEST_DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic_test_p3_prompt2 \
    PYTHONPATH=app app/.venv/bin/python -m pytest app/tests -m integration
    -> 20 passed, 24 deselected
  Same TEST_DATABASE_URL, full suite -> 44 passed; repeated 5 times
  PYTHONPATH=app app/.venv/bin/python -m pytest app/tests (no TEST_DATABASE_URL)
    -> 24 passed, 20 skipped with the explicit disposable-database reason
  Factory checks with config.DATABASE_URL:
    unset -> InMemorySink
    valid DSN -> PostgresSink
    invalid DSN -> psycopg.OperationalError; password_leaked=false
  Worker smoke, effectively_once, 100 deterministic events:
    worker_exit=0, db_rows=100, distinct_ids=100, distinct_keys=100,
    committed_offset=100, worker_stopped written=100 duplicates=0
  Storage-failure smoke (stop PostgreSQL, then produce 20 more events):
    at_least_once:    worker_exit=1, offset_before=20, offset_after=20,
                      db_rows=20, failed_event_row=0, written=20 duplicates=0
    effectively_once: worker_exit=1, offset_before=20, offset_after=20,
                      db_rows=20, failed_event_row=0, written=20 duplicates=0
    at_most_once:     worker_exit=1, offset_before=20, offset_after=21,
                      db_rows=20, failed_event_row=0, written=20 duplicates=0
    Post-write strategies left the failed event uncommitted; at_most_once
    committed it before the failed write, as designed.
  python -m compileall app/tests app/worker app/config.py -> ok
  git diff --check -> clean
Coordination/approvals:
  G1 shared edits were explicitly coordinated by prompt 2. No Kafka commit
  point was moved and no sustained-outage retry was added. G3 remains
  unapproved and unimplemented.
Evidence paths:
  Smoke run directories and JSONL: /tmp/opencode/p3smoke/<run-id>/
  Disposable databases in the local Compose PostgreSQL 16.13 instance:
  traffic_test_p3_prompt2 (integration tests) and
  traffic_smoke_p3_prompt2 (worker smoke; truncated between scenarios)
Open issues:
  - Sustained worker survival across a multi-second/minute outage is still
    blocked on G3; the baseline one-reconnect path still exits after a second
    failure.
  - The local host PostgreSQL service was stopped so the Compose service could
    bind port 5432; traffic-postgres and traffic-kafka are left running.
  - Local smoke environment only: Python 3.13 has no cp313 wheel for
    confluent-kafka==2.5.3, so librdkafka 2.5.3 was built into /usr/local and
    the smoke commands used LD_LIBRARY_PATH=/usr/local/lib. This is a host
    environment detail, not a repository change.
Next task:
  P3-04 dashboard data layer/UI (prompt 3), or P3-05 local experiments; both
  are independent local tasks.
```


### 2026-11-04 — P3-04 dashboard data layer and UI complete

```text
Task / date: P3-04 dashboard data layer and UI / 2026-11-04
Status: completed (local-only; no AWS/replica claim)
Files changed:
  dashboard/__init__.py (new; importable package)
  dashboard/settings.py (new; dashboard-only env boundary, stale/cache rules)
  dashboard/data.py (new; parameterized bounded read-only event queries)
  dashboard/metrics_reader.py (new; defensive JSONL parsing, worker health,
    interval-window rate aggregation, partition tracking)
  dashboard/replica.py (new; pg_is_in_recovery role, independent endpoint
    observations, optional WAL/replay observations and timeline checks)
  dashboard/loaders.py (new; independent failure results per data source)
  dashboard/app.py (new; Streamlit layout, filters, st.fragment timed refresh,
    explicit writer fallback, error display)
  dashboard/requirements.txt (new; streamlit==1.66.1, pandas==3.1.0,
    psycopg[binary]==3.3.7)
  dashboard/tests/conftest.py, test_settings.py, test_metrics_reader.py,
    test_data.py, test_replica.py, test_loaders.py, test_app.py (new)
  dashboard/README.md (installation, configuration, semantics, failure states,
    AWS metrics synchronization limitation, tests, remaining limitations)
  storage/agenticplan.md (P3-04 checkboxes, Section 7 dashboard checkbox, this
    execution-log entry)
  storage/agentdump.md (Prompt 4 handoff and Prompt 3 state)
Checks run and results:
  PYTHONPATH=app:. app/.venv/bin/python -m pytest dashboard/tests -m
    'not integration'
    -> 45 passed, 9 deselected (integration requires TEST_DATABASE_URL)
  TEST_DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic_test_p3_prompt3 \
    PYTHONPATH=app:. app/.venv/bin/python -m pytest dashboard/tests -m integration
    -> 9 passed, 45 deselected
  Same TEST_DATABASE_URL, full dashboard suite -> 54 passed
  TEST_DATABASE_URL=... PYTHONPATH=app:. app/.venv/bin/python -m pytest
    app/tests dashboard/tests -> 98 passed
  PYTHONPATH=app:. app/.venv/bin/python -m pytest app/tests dashboard/tests
    (no TEST_DATABASE_URL) -> 69 passed, 29 skipped with the explicit
    disposable-database reason
  Streamlit headless startup:
    python -m streamlit run dashboard/app.py --server.address 127.0.0.1
    --server.port 8599 -> /_stcore/health returned "ok"
  python -m compileall dashboard app/tests app/worker app/config.py -> ok
  git diff --check -> clean
Coverage highlights:
  Synthetic metrics: active, stopped, stale/no heartbeat, unknown, missing and
    empty files, malformed/partial/blank JSONL, missing optional fields,
    interval-total resets, unequal-window weighted rates, assign/revoke current
    partitions, selected-run glob, repeated reads without accumulation.
  AppTest/UI: missing all sources, writer down while metrics render, stale
    worker state, replica not configured (never zero lag), unavailable reader
    without silent writer fallback, rerun without double-counting, real writer
    event panel against the disposable database.
  DB-backed: parameterized filters, recent/bucket/worker bounds, read-only
    transaction rejection of INSERT, statement timeout, primary-role
    observation, absent replica, reader-on-primary, unreachable reader,
    sanitized DSN/password errors.
Coordination/approvals:
  No shared worker files or Kafka commit points changed in P3-04. Dashboard
  dependencies remain separate from app runtime requirements. No AWS access,
  no deployment and no commit performed. Real replica panels remain dependent
  on G2; the local Compose PostgreSQL is a primary, not a standby.
Evidence paths:
  Dashboard code and tests: dashboard/
  Disposable integration database used for these runs:
    traffic_test_p3_prompt3 on local PostgreSQL 16.13 (not committed)
  AppTest synthetic metrics used pytest tmp_path; no AWS or production data.
Open issues:
  - No real readable replica or Multi-AZ topology was exercised; replica
    absence/unavailability is tested, but a live standby backlog is not.
  - WAL byte backlog remains unavailable when timelines/permissions/LSNs are
    unavailable, by design.
  - Actual replica time-to-visibility and AWS failover evidence remain P3-06
    and are blocked on G2.
  - Dashboard query p95 on 300,000 rows remains P3-07; no performance claim is
    made here.
  - AWS worker JSONL files still require operator synchronization; no remote
    metrics transport exists.
Next task:
  P3-05 local reconciliation/failure rehearsal (prompt 4), or P3-06 after G2.
```

### 2026-11-04 — P3-05, local P3-06 probe, and local P3-07 complete

```text
Task / date: P3-05 local experiments; P3-06 probe and local rehearsal;
  P3-07 local performance/report / 2026-11-04
Status: completed locally; AWS P3-06 blocked on G2; sustained worker recovery
  blocked on G3
Files changed:
  storage/__init__.py, storage/scripts/__init__.py (new package)
  storage/scripts/manifest.py (new; expected-event manifest and validation)
  storage/scripts/util.py (new; DSN-safe labels/redaction, percentiles)
  storage/scripts/capture_expected.py (new; independent bounded audit replay)
  storage/scripts/analyze_storage.py (new; expected-ID reconciliation,
    critical loss, sequence gaps, duplicate-attempt summary)
  storage/scripts/metrics_summary.py (new; defensive JSONL aggregation)
  storage/scripts/probe_storage.py (new; PostgresSink probe, pending-event
    reuse, reader visibility, action markers, summary)
  storage/scripts/run_trial.py (new; isolated topic/group/DB trial runner with
    kill -9, PostgreSQL restart, drain wait, expected capture, reconciliation)
  storage/scripts/benchmark_dashboard.py (new; 300k COPY fixture, dashboard
    query benchmark uncached/cached/active-ingestion, EXPLAIN on slow queries)
  storage/scripts/collect_results.py (new; sanitized trial manifest/CSV)
  storage/tests/ (new; conftest plus manifest, capture, analysis, metrics,
    probe, benchmark, run-trial, collector, and replay integration tests)
  storage/experiments.md (new; exact runbook, isolation and cleanup warnings)
  docs/storage-replication.md (new; local report section and G2/G3 blockers)
  docs/README.md (storage report links)
  dashboard/data.py (exposed build_event_queries()/EventQuery used by the
    benchmark; fetch_event_summary now executes the same query objects)
  dashboard/README.md (experiment/benchmark/report links)
  storage/README.md (experiment tooling links)
  results/storage/ (sanitized run manifest, crash CSV, restart/probe/replay
    evidence, benchmark JSON/CSV; no DSNs or raw logs)
  storage/agenticplan.md (P3-05/P3-06-local/P3-07 checkboxes, this log)
  storage/agentdump.md (Prompt 5 handoff)
Checks run and results:
  docker compose config --quiet -> exit 0
  PYTHONPATH=app:. pytest app/tests dashboard/tests storage/tests
    -m 'not integration' -> 109 passed, 31 deselected
  TEST_DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic_test_p3_prompt4
    PYTHONPATH=app:. pytest app/tests dashboard/tests storage/tests
    -> 140 passed
  PYTHONPATH=app:. pytest storage/tests -m 'not integration'
    -> 40 passed, 2 deselected
  python -m compileall storage dashboard app/tests app/worker app/config.py
    -> ok
  git diff --check -> clean
  git status reviewed -> only expected working-tree changes; results/ contains
    sanitized summaries, runs/ remains ignored, no credentials in results
  Crash matrix (3 trials per strategy, unique topics/groups/DBs):
    at_least_once:   expected 899 x3, missing 0, critical missing 0
    effectively_once: expected 899/899/898, missing 0, critical missing 0
    at_most_once:    expected 899 x3, missing 0/0/1, critical missing 0
    All nine drained committed offsets to captured topic ends; producer
    delivery ~59.98 events/s; duplicate attempts observed 0 in random kills.
  Deterministic replay: same event through two PostgresSink instances ->
    True then False; written=1/duplicates=1; exactly one stored row.
  PostgreSQL restart rehearsal:
    no external restart: both original workers exit 1; 598/1077 expected IDs
      missing (144 critical); drain false (no worker alive) -> G3 blocker
    external restart: both original workers exit 1; replacements drain to
      0/1078 missing; labelled completed_after_external_restart, not survival
  Probe: 40 attempts, 37 acknowledged, 3 operational failures, one event
    reused across 4 attempts; first success after action completed 0.444 s;
    last-error-to-success 0.527 s; last-success-to-next-success gap 2.045 s;
    37 visibility samples explicitly unavailable (no READ_DATABASE_URL).
  Dashboard benchmark: 300,000 rows loaded by COPY in 3.837 s, ANALYZE 0.195 s;
    PostgreSQL 16.13 primary; 20 reps/scenario; max query p95 29.279 ms,
    max bundle p95 134.538 ms; active-ingestion max p95 134.707 ms; cached
    bundle p95 <=0.003 ms (cache hits). Subsecond target met.
Coordination/approvals:
  No AWS/RDS operation, failover, promotion, deployment, or commit performed.
  G2 remains blocked: no Person 1 handoff with RDS version/topology, writer or
  reader endpoints, TLS/CA, permissions, bootstrap or authorized failover.
  G3 remains unapproved/unimplemented: no sustained worker recovery claim.
  No Kafka commit points, sink retry semantics, InMemorySink semantics, or
  worker runtime dependencies were changed in this task.
Evidence paths:
  results/storage/run_manifest.json
  results/storage/crash_trials.csv
  results/storage/postgres_restart_rehearsal.json
  results/storage/probe_local_rehearsal.json
  results/storage/deterministic_replay.json
  results/storage/dashboard_benchmark.json
  results/storage/dashboard_benchmark.csv
  Raw runs (ignored): runs/p3-*-1793747527/, runs/p3-restart-*-1793747792/,
    runs/probe-local-1793747439/
  Disposable local DBs (not committed): traffic_test_p3_prompt4,
    traffic_perf_p3_prompt4, traffic_probe_p3_prompt4, plus per-trial
    p3_run_p3_* databases; local Compose PostgreSQL 16.13.
Open issues:
  - G2 blocks all AWS failover/replica evidence; P3-06 AWS bullets remain open.
  - G3 blocks sustained worker survival; baseline sink exits after a second
    failure and both workers exited the local PostgreSQL restart.
  - Random kills did not produce duplicate attempts; deterministic replay is the
    idempotency evidence. Do not present the 0 duplicate count as proof.
  - No readable replica exists locally; probe visibility is unavailable, never
    zero lag. Actual time-to-visibility remains AWS-dependent.
  - Worker metrics transport remains local-file only; AWS JSONL needs operator
    synchronization.
  - P3-07's Person 1 handoff bullet remains open because there is no AWS
    behavior to hand off; Person 2 numbers are recorded in the report.
Next task:
  P3-06 AWS procedure review and explicit G2 authorization (prompt 5), with no
  AWS mutation before approval. Do not report the local restart/probe as AWS
  failover evidence.
```
