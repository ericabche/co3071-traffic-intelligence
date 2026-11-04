-- Storage schema for Traffic Intelligence (Person 3).
--
-- Apply once per fresh database:
--
--     psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f storage/schema.sql
--
-- The bootstrap is repeatable: running this file again against an existing
-- events table is a no-op and never drops rows. That is not schema migration.
-- If an older table already exists with different columns or constraints,
-- CREATE TABLE IF NOT EXISTS leaves it untouched, so inspect it and apply an
-- explicit, reviewed migration instead of assuming this file made it correct.
--
-- The worker must not run this file or create tables at startup.

CREATE TABLE IF NOT EXISTS events (
    -- event_id is the deduplication key for at-least-once delivery. The
    -- primary key already gives it a unique index; no second unique index is
    -- created on this column.
    event_id     uuid PRIMARY KEY,
    camera_id    text NOT NULL,
    sequence     bigint NOT NULL,
    event_type   text NOT NULL,
    severity     text NOT NULL,
    detected_at  timestamptz NOT NULL,
    confidence   double precision NOT NULL,
    location     jsonb NOT NULL DEFAULT '{}'::jsonb,
    processed_at timestamptz NULL,
    processed_by text NULL,

    -- Gap detection uses this pair. It is a second dedup key: a different
    -- UUID with an already-used camera/sequence is a conflicting insert.
    CONSTRAINT events_camera_id_sequence_key UNIQUE (camera_id, sequence),

    -- These mirror events/schema.py EVENT_TYPES and SEVERITIES. Keep the two
    -- in step rather than weakening the database to match a stale worker.
    CONSTRAINT events_event_type_check CHECK (
        event_type IN ('accident', 'overspeeding', 'no_helmet', 'wrong_way', 'illegal_stop')
    ),
    CONSTRAINT events_severity_check CHECK (
        severity IN ('low', 'medium', 'high', 'critical')
    ),

    -- Confidence is inclusive at both ends. NaN also fails the upper bound
    -- in PostgreSQL because it sorts above every ordinary number.
    CONSTRAINT events_confidence_check CHECK (
        confidence >= 0.0 AND confidence <= 1.0
    ),

    -- Matches worker/processing.py, which rejects a falsy camera_id, so an
    -- event that passes worker validation is not rejected here.
    CONSTRAINT events_camera_id_not_empty_check CHECK (camera_id <> '')
);

-- Dashboard and reconciliation queries. The camera/sequence unique index
-- above already supports per-camera sequence-gap queries.
CREATE INDEX IF NOT EXISTS events_detected_at_idx
    ON events (detected_at);
CREATE INDEX IF NOT EXISTS events_event_type_severity_idx
    ON events (event_type, severity);
CREATE INDEX IF NOT EXISTS events_processed_by_idx
    ON events (processed_by);
