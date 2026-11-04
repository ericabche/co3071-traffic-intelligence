# Storage and replication — local experimental evidence

Status: local storage, reconciliation, dashboard and probe evidence is
implemented and reproducible. **AWS/RDS failover and replica evidence is
blocked on G2. Sustained worker recovery across a multi-second/minute outage is
blocked on G3.** No local result below is labelled an AWS result.

## Architecture and data path

```text
producer (one per run, keyed by camera_id)
  -> Kafka topic (four partitions)
  -> two workers (shared consumer group)
       validate -> process/stamp -> PostgresSink.write(event)
  -> PostgreSQL events table (per-event transaction)
```

Kafka delivery is at-least-once for `at_least_once`/`effectively_once`; the
table's `event_id` primary key makes the *row effect* idempotent. Under
`at_most_once` the offset is committed before processing, so a crash can lose
an event by design. `effectively_once` is at-least-once plus an idempotent
sink, not a Kafka transaction.

The ten-column table, both unique keys and the three dashboard indexes are in
`storage/schema.sql`. The schema bootstrap is repeatable but is not migration;
the worker never creates or migrates tables.

Important limitation: a connection can fail after PostgreSQL commits but before
the client sees the acknowledgement. A retry then observes a conflict and
returns `False`. Row effects stay exactly-once, but process `written`/
`duplicates` counters are observed outcomes, not a perfect physical-insert
audit. `duplicates` also includes `(camera_id, sequence)` collisions, not only
repeated event IDs. Reconciliation against stored `event_id`s is the audit.

## Crash-trial method

Each trial had a unique topic, consumer group, disposable database and metrics
directory. Settings: one producer, two workers, four partitions,
60 events/s target, 50 cameras, 0.02 s processing cost, 0.5 s metrics interval,
15 s producer run, and `kill -9` of one identified worker at 8 s. The producer
delivered about 59.98 events/s in every recorded run, so it was not the
bottleneck. Expected IDs came from an independent audit consumer after the
producer stopped; reconciliation compared those IDs with stored rows.

| Strategy | Trials | Expected IDs | Missing | Critical missing | Unrelated stored rows | Duplicate attempts observed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `at_least_once` | 3 | 899, 899, 899 | 0, 0, 0 | 0, 0, 0 | 0 | 0 |
| `effectively_once` | 3 | 899, 899, 898 | 0, 0, 0 | 0, 0, 0 | 0 | 0 |
| `at_most_once` | 3 | 899, 899, 899 | 0, 0, **1** | 0, 0, 0 | 0 | 0 |

All nine trials drained their captured topic ends. Survivor drain waits were
10.61–11.61 s after the producer stopped. Person 2's recovery analyzer reported
crash-handover detection of **13.0–13.6 s** (the 10 s session timeout plus
metrics/assignment resolution), catch-up of 0.54–3.18 s (mean 1.65 s), and
total partition outage of 13.66–16.35 s. These are recorded in each run's
`recovery.txt`.

`at_most_once` lost one event in one of three random trials (1 / 2697 expected
events, 0.037%; no critical loss). A random kill does **not** promise a loss in
every trial; the honest result is 2 loss-free trials and 1 loss trial. The two
post-write strategies had no missing Kafka-confirmed IDs in any of their three
trials.

### Duplicate attempts versus duplicate rows

The random kills did not land in the narrow window between the sink's database
commit and the worker's Kafka offset commit, so all nine trials observed
`duplicates_suppressed=0`. That is a measured outcome, not evidence that
deduplication is absent.

Deterministic replay provides the complementary evidence. The same event written
through two independent `PostgresSink` instances returned `True` then `False`,
incremented `written=1`/`duplicates=1`, and left exactly one row with the first
`processed_by`. See `results/storage/deterministic_replay.json` and
`storage/tests/test_storage_replay_integration.py`.

Metrics totals for `kill -9` victims are lower bounds: `*_total` resets each
sample and the final partial window and shutdown counters are lost. The
reconciliation counts, not metrics sums, establish completeness.

## PostgreSQL restart rehearsal

These are local Docker Compose restarts, not replicated RDS failover.

| Trial | Restart time | Original workers | Missing IDs | Critical missing | Drain |
| --- | ---: | --- | ---: | ---: | --- |
| No external intervention | 3.516 s | both exited code 1 | **598 / 1077 (55.5%)** | **144 / 257 (56.0%)** | no worker alive |
| External worker restart | 0.746 s | both exited code 1; replacements started | 0 / 1078 | 0 / 216 | 0 lag |

The no-intervention result is the G3 blocker: the baseline sink's one
reconnect/one insert retry exhausted, both workers exited, and the backlog was
not drained. The external-restart trial is labelled
`completed_after_external_restart`; it shows that a replacement worker can drain
the same idempotent table, **not** that the original worker survived. No
sustained-worker-recovery claim is made.

## Storage probe rehearsal

The probe uses the real `PostgresSink` but retries a pending event at a bounded
probe interval. That is probe-level retry, not a change to the worker's sink
contract. Local command: `docker compose restart postgres` after 5 s; probe
interval 0.5 s, duration 20 s; no read endpoint.

| Measure | Recorded value |
| --- | ---: |
| Attempts / acknowledged | 40 / 37 |
| Failed attempts | 3 (`operational`) |
| Events needing retries | 1 (4 attempts for that event ID) |
| Action command duration | 1.65 s |
| First success after action completed | 0.444 s |
| First success after the last error | 0.527 s |
| Last-success-to-next-success gap across the outage | 2.045 s |
| Replica visibility samples | 0 observed, 37 explicitly unavailable |

The `first_success_after_action_requested` value (0.047 s) is not a recovery
time: one write succeeded after the request marker but before the container
went down. The completed-action, last-error and last-success gaps are the
reportable local bounds. With no `READ_DATABASE_URL`, replica visibility is
unavailable, never “zero lag”. Raw evidence:
`results/storage/probe_local_rehearsal.json`, with the JSONL under ignored
`runs/probe-local-1793747439/`.

## Dashboard query performance

Fixture: 300,000 valid, uniquely keyed events in a disposable database,
generated with seed 3071, loaded by `COPY` in 3.837 s, followed by `ANALYZE`
(0.195 s). PostgreSQL 16.13 primary, local Docker Compose. Host: AMD Ryzen 7
7840HS, 16 logical CPUs, Linux x86_64, Python 3.13.13. Every query was run 20
times per scenario. The benchmark imports the dashboard's own query builder, so
the SQL is the UI's SQL.

| Scenario | Bundle p50 / p95 (ms) | Slowest single query p50 / p95 (ms) |
| --- | ---: | ---: |
| All time | 130.082 / 134.538 | 25.182 / 29.279 |
| Last 24 h | 90.744 / 94.857 | 16.106 / 21.068 |
| Last hour, overspeeding | 37.459 / 41.985 | 4.343 / 6.900 |
| Critical, last 24 h | 39.259 / 43.753 | 5.396 / 9.594 |
| Camera + last 24 h | 32.469 / 36.608 | 3.269 / 4.897 |
| Worker + last 24 h | 95.145 / 99.578 | 15.450 / 19.859 |

The subsecond target is met: maximum query p95 **29.279 ms**, maximum bundle
p95 **134.538 ms**. With the dashboard's TTL cache path (hits only, not a
database measurement), bundle p95 was ≤0.003 ms. Under 16.70 s of local active
ingestion (315 probe rows, ~18.86 writes/s), the maximum bundle p95 was
**134.707 ms** and the maximum query p95 **30.604 ms**. No query exceeded 1 s,
so no slow-query plan was needed.

The benchmark uses a TTL cache stand-in for `st.cache_data` because starting a
Streamlit runtime would add UI overhead not relevant to database query timing.
Cached numbers are cache-hit latency, not a claim about database speed.
Full per-query results: `results/storage/dashboard_benchmark.json` and
`.csv`.

## Reproduction

Exact commands, isolation rules, cleanup warnings and test commands are in
`storage/experiments.md`. The run manifest records the Git commit, dirty-tree
state, Python/platform, PostgreSQL version, database topology, trial count and
per-trial producer rates. All reported numbers trace to:

```text
results/storage/run_manifest.json
results/storage/crash_trials.csv
results/storage/postgres_restart_rehearsal.json
results/storage/probe_local_rehearsal.json
results/storage/deterministic_replay.json
results/storage/dashboard_benchmark.json
results/storage/dashboard_benchmark.csv
runs/<run-id>/...                  (ignored raw evidence)
```

Raw JSONL and logs are intentionally not committed.

## Handoff

- **Person 2 / worker:** crash handover detection was 13.0–13.6 s under
  `session.timeout.ms=10000`; survivor catch-up 0.54–3.18 s; post-write
  strategies had 0 missing expected IDs in 3/3 trials; `at_most_once` lost 1
  event in 1/3 trials. The local PostgreSQL restart killed both original
  workers (598 missing), so G3 remains open. Random kills produced 0 duplicate
  attempts; deterministic replay produced one row with `duplicates=1`.
- **Person 1 / RDS:** no AWS endpoint, TLS, replica or failover test was run.
  The probe and report are ready to record an authorized G2 failover; local
  restart timing is not an RDS result.
- **Dashboard:** local 300k-row queries are comfortably below 1 s p95; active
  ingestion did not change that conclusion.

## Unresolved blockers and limitations

- G2: RDS topology, writer/reader endpoints, TLS/CA, credentials, backup
  bootstrap and authorized failover action are not supplied.
- G3: no approved sustained-outage retry policy; the original workers do not
  survive a local PostgreSQL restart.
- No readable replica locally; Multi-AZ standby is not readable. Replica
  visibility remains unavailable rather than a green zero-lag state.
- Random crash timing may miss the write/offset-commit window; deterministic
  replay is the idempotency evidence.
- Worker metrics files are local only; AWS files need operator synchronization.
