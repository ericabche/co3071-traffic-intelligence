"""The boundary between the workers and the storage layer.

Keeping this interface fixed lets the worker and the database be built
independently: only PostgresSink's internals change when the real store
arrives, and nothing in worker/main.py moves.
"""

from __future__ import annotations

import threading
from typing import Protocol

import config
from events.schema import TrafficEvent


# The ten columns the sink inserts. Constructor-time verification catches a
# missing table or an incompatible leftover schema before the first event
# instead of failing in the middle of a run.
EXPECTED_COLUMNS = frozenset(
    {
        "event_id",
        "camera_id",
        "sequence",
        "event_type",
        "severity",
        "detected_at",
        "confidence",
        "location",
        "processed_at",
        "processed_by",
    }
)

# A connection attempt must not hang forever on an unreachable host. A value
# already supplied in the DSN wins so operators can tune it.
DEFAULT_CONNECT_TIMEOUT_SECONDS = 5

_INSERT_SQL = """
INSERT INTO events (
    event_id,
    camera_id,
    sequence,
    event_type,
    severity,
    detected_at,
    confidence,
    location,
    processed_at,
    processed_by
) VALUES (
    %s::uuid,
    %s,
    %s,
    %s,
    %s,
    %s::timestamptz,
    %s,
    %s,
    %s::timestamptz,
    %s
)
ON CONFLICT DO NOTHING
"""

_SCHEMA_COLUMNS_SQL = """
SELECT a.attname
FROM pg_attribute AS a
WHERE a.attrelid = to_regclass('events')
  AND a.attnum > 0
  AND NOT a.attisdropped
ORDER BY a.attnum
"""

_INSERT_PRIVILEGE_SQL = "SELECT has_table_privilege('events', 'INSERT')"


class SinkClosedError(RuntimeError):
    """Raised when write() is used after the sink was explicitly closed."""


class StorageConfigurationError(RuntimeError):
    """The configured storage is unusable as the events store.

    Covers an invalid DSN, a missing/incompatible events table, and missing
    INSERT privilege.
    """


def _load_driver():
    """Import psycopg only when the PostgreSQL path is used.

    Memory-only development must keep working on a machine that has not
    installed the database extra. All PostgreSQL-specific imports therefore
    live here rather than at module import time.
    """

    try:
        import psycopg
        from psycopg.conninfo import conninfo_to_dict, make_conninfo
        from psycopg.types.json import Jsonb
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise RuntimeError(
            "PostgreSQL storage requires psycopg; install the application "
            "requirements before setting DATABASE_URL"
        ) from exc
    return psycopg, conninfo_to_dict, make_conninfo, Jsonb


class Sink(Protocol):
    """The contract every sink implements.

    A Protocol rather than a base class: any object with these two methods
    satisfies it, so an implementation need not inherit from anything. Type
    checkers verify the shape; nothing is enforced at runtime.
    """

    # Counter attributes are part of the contract because worker/main.py logs
    # both at shutdown. They count this process's observed outcomes, not a
    # perfect audit of physical rows.
    written: int
    duplicates: int

    def write(self, event: TrafficEvent) -> bool:
        """Persist one event.

        Returns True when the event was newly written and False when it was
        already stored. That boolean is the duplicate count for the failure
        experiment, so an implementation must not always return True.
        """
        ...

    def close(self) -> None:
        """Release anything held open. Must tolerate being called twice."""
        ...


class InMemorySink:
    """Stand-in that lets the worker run before a database exists.

    Deduplicates on event_id exactly as the real table should.

    Two limits worth knowing. The set of seen ids grows without bound, so a
    run of several million events consumes noticeable memory. And because
    each worker holds its own instance, no worker can see what another has
    written — duplicates after a crash only become measurable once a shared
    store is in place.
    """

    def __init__(self) -> None:
        self._seen: set[str] = set()
        # The worker loop is single-threaded today, so this lock is never
        # contended. It is here so that moving to a thread pool later cannot
        # silently corrupt the counters.
        self._lock = threading.Lock()
        self.written = 0
        self.duplicates = 0

    def write(self, event: TrafficEvent) -> bool:
        with self._lock:
            # Check and insert must be one atomic step: two threads testing
            # membership before either inserts would both count a write.
            if event.event_id in self._seen:
                self.duplicates += 1
                return False
            self._seen.add(event.event_id)
            self.written += 1
            return True

    def close(self) -> None:
        # Nothing to release. Defined so this class satisfies Sink and can be
        # swapped for PostgresSink without any other change.
        pass


class PostgresSink:
    """Store events in PostgreSQL with an idempotent per-event insert.

    The events table has two unique keys: the event_id primary key and
    (camera_id, sequence). The insert therefore uses ``ON CONFLICT DO NOTHING``
    with no conflict target: naming only event_id would let a camera/sequence
    collision raise instead of being absorbed. Neither a duplicate event_id
    nor a duplicate camera/sequence overwrites the row stored first, so
    processed_at/processed_by remain those of the original handling.

    Each write is one transaction. Counters change only after that
    transaction's commit succeeds. A single psycopg.OperationalError causes
    the connection to be discarded, a new connection to be opened from the
    original endpoint (so DNS can select a new writer after failover), and the
    same event to be retried once. A second failure is propagated.

    Commit acknowledgement can be lost after PostgreSQL committed. The retry
    then observes a conflict and returns False, so process counters describe
    observed outcomes rather than physical inserts. Row effects remain
    exactly-once; reconciliation against stored event_ids is the audit.
    ``duplicates`` also includes camera/sequence collisions, not only repeated
    event ids.

    This class is intentionally single-connection and not shareable between
    worker processes.
    """

    def __init__(self, dsn: str) -> None:
        if not dsn or not dsn.strip():
            raise ValueError("PostgresSink requires a non-empty DATABASE_URL")

        self.written = 0
        self.duplicates = 0
        # The worker loop is single-threaded today, but the counters and the
        # connection are protected so a future thread pool cannot race them.
        self._lock = threading.Lock()
        self._closed = False
        self._conn = None

        (
            self._psycopg,
            self._conninfo_to_dict,
            self._make_conninfo,
            self._Jsonb,
        ) = _load_driver()

        self._conninfo = self._build_conninfo(dsn)

        # Fails at construction rather than on the first event: a worker that
        # runs for a minute and then dies is harder to diagnose than one that
        # refuses to start. No memory fallback is possible from here.
        try:
            self._conn = self._connect()
        except BaseException:
            self._discard_connection()
            raise

    def _build_conninfo(self, dsn: str) -> str:
        """Add a bounded connect timeout without discarding DSN settings.

        Every other keyword — notably sslmode and any CA configuration — is
        preserved. The resulting conninfo is never logged: it contains the
        password.
        """

        try:
            params = self._conninfo_to_dict(dsn)
            params.setdefault(
                "connect_timeout", str(DEFAULT_CONNECT_TIMEOUT_SECONDS)
            )
            return self._make_conninfo(**params)
        except Exception as exc:
            # Do not echo the DSN or the driver message: either can contain
            # the password from a malformed connection string. Suppress the
            # chained exception for the same reason.
            raise StorageConfigurationError(
                "invalid DATABASE_URL for PostgreSQL storage "
                f"({type(exc).__name__})"
            ) from None

    def _connect(self):
        """Open and verify one connection. Raises on any unusable state."""

        conn = self._psycopg.connect(self._conninfo, autocommit=True)
        try:
            self._verify_schema(conn)
        except BaseException:
            try:
                conn.close()
            except Exception:
                pass
            raise
        return conn

    @staticmethod
    def _verify_schema(conn) -> None:
        """Check the expected table/columns and INSERT privilege without writing.

        A fake event is deliberately not inserted: verification must not leave
        rows behind or race a real event through the dedup keys.
        """

        with conn.cursor() as cur:
            cur.execute(_SCHEMA_COLUMNS_SQL)
            columns = {row[0] for row in cur.fetchall()}

            if not columns:
                raise StorageConfigurationError(
                    "events table not found; apply storage/schema.sql first"
                )

            missing = sorted(EXPECTED_COLUMNS - columns)
            if missing:
                raise StorageConfigurationError(
                    "events table is missing required columns: "
                    + ", ".join(missing)
                    + "; apply storage/schema.sql or a reviewed migration"
                )

            cur.execute(_INSERT_PRIVILEGE_SQL)
            row = cur.fetchone()
            if not row or not row[0]:
                raise StorageConfigurationError(
                    "database user lacks INSERT privilege on events"
                )

    def _require_connection(self):
        if self._conn is None:
            self._conn = self._connect()
        return self._conn

    def _discard_connection(self) -> None:
        conn = self._conn
        self._conn = None
        if conn is not None:
            try:
                conn.close()
            except Exception:
                # A broken connection may also fail while closing. Dropping
                # the reference is all that remains useful.
                pass

    def _write_once(self, event: TrafficEvent) -> bool:
        conn = self._require_connection()

        # autocommit=True plus an explicit transaction gives one COMMIT per
        # event while still letting the transaction context roll back on any
        # error. Counters are updated only after the context exits, so a
        # failed COMMIT cannot look like a successful write.
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    _INSERT_SQL,
                    (
                        event.event_id,
                        event.camera_id,
                        event.sequence,
                        event.event_type,
                        event.severity,
                        event.detected_at,
                        event.confidence,
                        self._Jsonb(event.location),
                        event.processed_at,
                        event.processed_by,
                    ),
                )
                inserted = cur.rowcount == 1

        if inserted:
            self.written += 1
            return True

        self.duplicates += 1
        return False

    def write(self, event: TrafficEvent) -> bool:
        with self._lock:
            if self._closed:
                raise SinkClosedError(
                    "PostgresSink is closed; write() is not allowed"
                )

            try:
                return self._write_once(event)
            except self._psycopg.OperationalError:
                # The connection (or its commit acknowledgement) failed.
                # Discard it, reconnect from the original endpoint, then try
                # the same event exactly once more. The insert is idempotent,
                # including the ambiguous case where the first COMMIT landed.
                self._discard_connection()
                self._conn = self._connect()
                try:
                    return self._write_once(event)
                except self._psycopg.OperationalError:
                    self._discard_connection()
                    raise

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._discard_connection()


def build_sink() -> Sink:
    """Select storage from configuration.

    An unset or blank DATABASE_URL keeps memory-only development working. Once
    a value is configured, a broken database must fail startup rather than
    silently fall back to memory.
    """

    # P3-01's approved wiring adds DATABASE_URL to config.py. getattr keeps
    # this factory importable until that shared change lands.
    dsn = getattr(config, "DATABASE_URL", "")
    if isinstance(dsn, str) and dsn.strip():
        return PostgresSink(dsn.strip())
    return InMemorySink()
