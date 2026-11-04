# Storage & replication — Person 3

Database schema and the sink implementation that workers write
processed events into. RDS Postgres with a read replica or Multi-AZ.

The events table needs a UNIQUE constraint on `event_id`; that is
what turns at-least-once delivery into an exactly-once effect.
See `app/worker/sink.py` for the interface to implement.

## Scope

You own:

- `storage/schema.sql` — the table, constraints and indexes.
- `PostgresSink` in `app/worker/sink.py`.
- `dashboard/` — worker health, event counts, replica status.
- the replica-failover experiment and its section of the report.

Person 1 provisions RDS and supplies the DSN. Person 2 owns the worker;
the two small edits you need in their files are listed under
[Wiring](#wiring-coordinate-with-person-2).

## The contract

`app/events/schema.py:6-15` is authoritative. The table mirrors the
`TrafficEvent` dataclass, so changing one means changing the other.

| Column | Type | Notes |
| --- | --- | --- |
| `event_id` | `uuid` | primary key; the dedup key |
| `camera_id` | `text` | not null; also the Kafka partition key |
| `sequence` | `bigint` | not null; per-camera, assigned at generation |
| `event_type` | `text` | not null; one of `EVENT_TYPES` |
| `severity` | `text` | not null; one of `SEVERITIES` |
| `detected_at` | `timestamptz` | not null; ISO string from the generator |
| `confidence` | `double precision` | not null; 0.0–1.0 |
| `location` | `jsonb` | not null, default `'{}'` |
| `processed_at` | `timestamptz` | null until handled |
| `processed_by` | `text` | null until handled |

Constraints:

- `UNIQUE (event_id)` — the whole point of the table. A reprocessed event
  is stored once, not twice.
- `UNIQUE (camera_id, sequence)` — gap detection checks this pair.
- `CHECK` on `event_type` and `severity`, mirroring the tuples in
  `app/events/schema.py`. `processing.validate` mirrors the same rules
  (`app/worker/processing.py:30-33`), so a row that reaches the database
  should never be rejected by a constraint.

Indexes for the dashboard: `(detected_at)`, `(event_type, severity)` and
`(processed_by)`.

## Sink behaviour

The `Sink` protocol is three requirements (`app/worker/sink.py:16-36`):

1. **`write(event) -> bool`** — `True` only when a row was actually
   inserted. With psycopg that is `cursor.rowcount == 1`. Returning `True`
   unconditionally zeroes the duplicate measurement.
2. **`close()`** — must tolerate being called twice.
3. **`.written` and `.duplicates`** — `worker/main.py:270-271` logs both in
   its `finally` block. `InMemorySink` has them; a sink without them
   crashes the worker on shutdown.

Implementation notes:

- Use `INSERT ... ON CONFLICT DO NOTHING` **without** a conflict target.
  There are two unique constraints; naming only `event_id` leaves a
  `(camera_id, sequence)` collision raising instead of being absorbed.
  `rowcount` still means what the protocol needs.
- Commit per event. Batching would blur the boundary the failure
  experiment measures.
- Fail in `__init__` rather than on the first event — the stub explains
  why.
- Reconnect on `psycopg.OperationalError` and retry the insert once.
  Retrying is safe because the insert is idempotent. Without this, an RDS
  failover kills the worker and the experiment measures a crash instead of
  storage availability.
- `detected_at` and `processed_at` arrive as ISO strings; cast them with
  `%s::timestamptz`. `location` is a dict; adapt it as `jsonb`.

## Wiring (coordinate with Person 2)

The worker now builds its sink through `build_sink()` at
`app/worker/main.py:157`. The coordinated shared-file changes are:

- `build_sink()` in `sink.py` returns `PostgresSink` when `DATABASE_URL` is
  set, otherwise `InMemorySink`.
- Add `DATABASE_URL` to `app/config.py` and `app/.env.example`.
- Change `sink = InMemorySink()` to `sink = build_sink()`.
- Add `psycopg[binary]` to `app/requirements.txt`.
- Add a `postgres` service to `docker-compose.yml`. It is a shared file,
  so tell the others rather than editing around them.

## Local development

The worker runs from `app/`, so all commands below start there.

```bash
docker compose up -d postgres
export DATABASE_URL=postgresql://postgres:traffic@localhost:5432/traffic
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f ../storage/schema.sql
```

The schema is applied manually, not by a Compose init-volume hook: hooks only
run for a fresh volume, so they would silently skip an existing database. The
script uses `IF NOT EXISTS` and can be re-applied safely, but that is bootstrap
idempotence, not migration — an incompatible existing table needs a reviewed
migration rather than silent success.

Then the normal three terminals from the root README, with
`COMMIT_STRATEGY=effectively_once`.

## Verification

- [ ] Round-trip a `TrafficEvent`: write it, select it back, fields match
      (`detected_at` included — the timezone is the easy thing to lose).
- [ ] Write the same event twice: `True` then `False`, and one row.
- [ ] `.duplicates == 1` after the second write; the worker logs it at
      shutdown.
- [ ] `kill -9` one of two workers under `effectively_once`: no event
      lost, `count(*) == count(distinct event_id)`.
- [ ] Restart Postgres mid-run: the worker reconnects and keeps writing.
- [ ] Dashboard queries stay under a second on a few hundred thousand
      rows.

Put the sink tests in `app/tests/`, so `from worker.sink import ...`
resolves the same way it does at runtime.

## Experiments

The reproducible runbook is [`experiments.md`](experiments.md), with tooling
under `scripts/` and sanitized results under
[`../results/storage/`](../results/storage/). The report section is
[`../docs/storage-replication.md`](../docs/storage-replication.md).

**Duplicate suppression.** The unique constraint makes duplicate *rows*
impossible, so the measurable quantity is conflicting insert attempts —
which the sink already counts as `duplicates`. `at_least_once` and
`effectively_once` behave the same against this table, because the table
does the deduplication; the strategy only changes what a crash costs.
Report insert attempts against rows written, and use `at_most_once` to
show the loss side.

**Replica failover.** Needs Person 1's RDS. Measure the time from failover
to the first successful write (your reconnect path), and the read replica's
lag while it catches up. Rehearse the reconnect logic locally with
`docker compose restart postgres` — it is the same failure shape without
the AWS bill.

Multi-AZ and a read replica are not the same thing: a Multi-AZ standby is
not readable, so the dashboard's replica panel needs an actual read
replica. Confirm with Person 1 which one is being provisioned.

## Report

`docs/README.md` reserves results for scaling, failure recovery and
**replica failover**; yours is the last one, plus the storage numbers the
other two experiments depend on. Final numbers and graphs go in `results/`
— raw `metrics/*.jsonl` and `runs/` are ignored (`.gitignore:58-62`).

## References

| File | What it settles |
| --- | --- |
| `app/events/schema.py:6-15` | Columns, nullability, both unique keys |
| `app/worker/sink.py:16-103` | The interface and the stub to fill in |
| `app/worker/main.py:237-242,270-271` | How the sink is called and logged |
| `app/worker/processing.py:30-33` | Validation the table constraints mirror |
| `app/metrics/emit.py` | The JSONL the dashboard reads |
| `dashboard/README.md` | What the dashboard has to show |
| `docs/README.md` | Which experiment results the report needs |
