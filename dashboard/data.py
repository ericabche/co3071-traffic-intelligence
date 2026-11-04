"""Read-only, bounded PostgreSQL access for the dashboard.

Every query here is parameterized, bounded (recent-row/bucket/worker limits),
and executed inside a read-only transaction with a statement timeout.  The
module never imports Streamlit and never returns a raw DSN.
"""

from __future__ import annotations

import math
import re
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Iterator, Mapping, Sequence
from urllib.parse import urlsplit

try:  # The dashboard normally runs with app/ on PYTHONPATH.
    from events.schema import EVENT_TYPES, SEVERITIES
except ImportError:  # Keep the dashboard usable when only the repo root is on the path.
    EVENT_TYPES = (
        "accident",
        "overspeeding",
        "no_helmet",
        "wrong_way",
        "illegal_stop",
    )
    SEVERITIES = ("low", "medium", "high", "critical")

MAX_RECENT_EVENTS = 100
MAX_BUCKETS = 500
MAX_WORKER_ROWS = 20
MAX_BUCKET_INTERVAL_SECONDS = 86_400


class DataUnavailable(RuntimeError):
    """A dashboard data source is not configured, reachable, or usable."""

    def __init__(
        self,
        operation: str,
        message: str,
        *,
        error_type: str | None = None,
    ) -> None:
        self.operation = operation
        self.message = message
        self.error_type = error_type
        super().__init__(f"{operation}: {message}")


class DatabaseNotConfigured(DataUnavailable):
    def __init__(self, variable: str) -> None:
        super().__init__(
            "configuration",
            f"{variable} is not set; this panel is not configured",
        )


def _driver():
    try:
        import psycopg
        from psycopg.conninfo import conninfo_to_dict, make_conninfo
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise DataUnavailable(
            "configuration",
            "psycopg is not installed; install dashboard/requirements.txt",
            error_type="ImportError",
        ) from exc
    return psycopg, conninfo_to_dict, make_conninfo


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _redact(text: str, *dsns: str) -> str:
    secrets: set[str] = set()
    for dsn in dsns:
        if not dsn:
            continue
        secrets.add(dsn)
        try:
            _, conninfo_to_dict, _ = _driver()
            password = conninfo_to_dict(dsn).get("password")
            if password:
                secrets.add(password)
        except Exception:
            pass
    result = text
    for secret in sorted(secrets, key=len, reverse=True):
        if secret:
            result = result.replace(secret, "[redacted]")
    result = re.sub(r"(?i)(password\s*=\s*)[^\s;]+", r"\1[redacted]", result)
    result = re.sub(
        r"(?i)(://[^:/@\s]+:)[^@\s]+@", r"\1[redacted]@", result
    )
    return result


def safe_error_message(exc: BaseException, *dsns: str) -> str:
    """Return a one-line error that never contains a DSN or password."""

    text = str(exc).strip()
    if not text:
        text = type(exc).__name__
    first_line = text.splitlines()[0]
    return _redact(first_line, *dsns)


def endpoint_label(dsn: str) -> str:
    """Describe an endpoint without exposing credentials.

    A password is never included.  The user/database/host are useful for an
    operator to tell writer and replica apart.
    """

    if not dsn or not dsn.strip():
        return "not configured"
    try:
        _, conninfo_to_dict, _ = _driver()
        params = conninfo_to_dict(dsn.strip())
        host = (
            params.get("host")
            or params.get("hostaddr")
            or "configured host"
        )
        port = params.get("port") or "5432"
        database = params.get("dbname") or "configured database"
        user = params.get("user")
        label = f"{host}:{port}/{database}"
        if user:
            label += f" as {user}"
        return label
    except Exception:
        try:
            parsed = urlsplit(dsn.strip())
            host = parsed.hostname or "configured host"
            port = parsed.port or 5432
            database = parsed.path.lstrip("/") or "configured database"
            label = f"{host}:{port}/{database}"
            if parsed.username:
                label += f" as {parsed.username}"
            return label
        except Exception:
            return "configured endpoint (details hidden)"


def build_conninfo(
    dsn: str,
    *,
    connect_timeout_seconds: float = 3.0,
    statement_timeout_ms: int = 2000,
    application_name: str = "traffic-dashboard",
) -> str:
    """Add bounded timeouts and read-only defaults to a supplied DSN."""

    if not dsn or not dsn.strip():
        raise DatabaseNotConfigured("DATABASE_URL")
    if connect_timeout_seconds <= 0:
        raise ValueError("connect_timeout_seconds must be > 0")
    if statement_timeout_ms <= 0:
        raise ValueError("statement_timeout_ms must be > 0")

    _, conninfo_to_dict, make_conninfo = _driver()
    try:
        params = conninfo_to_dict(dsn.strip())
    except Exception as exc:
        raise DataUnavailable(
            "configuration",
            "invalid database URL (details hidden)",
            error_type=type(exc).__name__,
        ) from None

    params.setdefault(
        "connect_timeout", str(max(1, math.ceil(connect_timeout_seconds)))
    )
    params.setdefault("application_name", application_name)
    existing_options = str(params.get("options", "")).strip()
    bounded_options = " ".join(
        part
        for part in (
            existing_options,
            f"-c statement_timeout={int(statement_timeout_ms)}",
            f"-c lock_timeout={int(statement_timeout_ms)}",
            "-c default_transaction_read_only=on",
        )
        if part
    )
    params["options"] = bounded_options
    return make_conninfo(**params)


@contextmanager
def read_only_connection(
    dsn: str,
    *,
    connect_timeout_seconds: float = 3.0,
    statement_timeout_ms: int = 2000,
    application_name: str = "traffic-dashboard",
) -> Iterator[Any]:
    """Yield a psycopg connection whose transactions are read-only.

    The connection is short-lived and never shared between requests.  Both
    the libpq options and psycopg's ``read_only`` flag enforce the boundary.
    """

    if not dsn or not dsn.strip():
        raise DatabaseNotConfigured("DATABASE_URL")

    psycopg, _, _ = _driver()
    try:
        conninfo = build_conninfo(
            dsn,
            connect_timeout_seconds=connect_timeout_seconds,
            statement_timeout_ms=statement_timeout_ms,
            application_name=application_name,
        )
        conn = psycopg.connect(conninfo, autocommit=True)
    except DataUnavailable:
        raise
    except Exception as exc:
        raise DataUnavailable(
            "connect",
            safe_error_message(exc, dsn),
            error_type=type(exc).__name__,
        ) from None

    try:
        conn.read_only = True
        yield conn
    except DataUnavailable:
        raise
    except psycopg.errors.QueryCanceled as exc:
        raise DataUnavailable(
            "query",
            f"statement exceeded the {int(statement_timeout_ms)} ms timeout",
            error_type=type(exc).__name__,
        ) from None
    except psycopg.OperationalError as exc:
        raise DataUnavailable(
            "query",
            "database connection failed while reading",
            error_type=type(exc).__name__,
        ) from None
    except psycopg.Error as exc:
        raise DataUnavailable(
            "query",
            safe_error_message(exc, dsn),
            error_type=type(exc).__name__,
        ) from None
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _configure_transaction(conn: Any, statement_timeout_ms: int) -> None:
    with conn.cursor() as cur:
        cur.execute("SET TRANSACTION READ ONLY")
        cur.execute(
            "SELECT set_config('statement_timeout', %s, true)",
            (f"{int(statement_timeout_ms)}ms",),
        )


def _normalize_text_values(
    values: Sequence[str] | None,
    allowed: Sequence[str],
    label: str,
) -> tuple[str, ...]:
    if not values:
        return ()
    normalized: list[str] = []
    for value in values:
        text = str(value).strip()
        if not text:
            continue
        if text not in allowed:
            raise ValueError(f"unknown {label}: {text!r}")
        if text not in normalized:
            normalized.append(text)
    return tuple(normalized)


@dataclass(frozen=True)
class EventFilters:
    since: datetime | None = None
    until: datetime | None = None
    event_types: tuple[str, ...] = ()
    severities: tuple[str, ...] = ()
    camera_id: str | None = None
    processed_by: str | None = None


@dataclass(frozen=True)
class EventCount:
    label: str
    count: int


@dataclass(frozen=True)
class DetectedBucket:
    start: datetime
    count: int


@dataclass(frozen=True)
class RecentEvent:
    event_id: str
    camera_id: str
    sequence: int
    event_type: str
    severity: str
    detected_at: datetime
    confidence: float
    location: Mapping[str, Any] = field(default_factory=dict)
    processed_at: datetime | None = None
    processed_by: str | None = None


@dataclass(frozen=True)
class EventSummary:
    total_events: int
    by_type: tuple[EventCount, ...]
    by_severity: tuple[EventCount, ...]
    buckets: tuple[DetectedBucket, ...]
    worker_contribution: tuple[EventCount, ...]
    recent_events: tuple[RecentEvent, ...]
    fetched_at: datetime
    source_label: str
    endpoint: str
    bucket_interval_seconds: int
    bucket_limit: int
    bucket_truncated: bool
    recent_limit: int


@dataclass(frozen=True)
class EventQuery:
    """One parameterized dashboard query.

    Exposed so the storage performance benchmark can execute exactly the SQL
    the dashboard uses instead of maintaining a second copy that could drift.
    """

    name: str
    sql: str
    params: tuple[Any, ...]


def build_where(filters: EventFilters) -> tuple[str, list[Any]]:
    """Build a fixed SQL fragment; every user value is a bound parameter."""

    event_types = _normalize_text_values(filters.event_types, EVENT_TYPES, "event type")
    severities = _normalize_text_values(filters.severities, SEVERITIES, "severity")

    since = _utc(filters.since) if filters.since is not None else None
    until = _utc(filters.until) if filters.until is not None else None
    if since is not None and until is not None and since > until:
        raise ValueError("since must be earlier than or equal to until")

    clauses: list[str] = []
    params: list[Any] = []
    if since is not None:
        clauses.append("detected_at >= %s")
        params.append(since)
    if until is not None:
        clauses.append("detected_at <= %s")
        params.append(until)
    if event_types:
        clauses.append("event_type = ANY(%s)")
        params.append(list(event_types))
    if severities:
        clauses.append("severity = ANY(%s)")
        params.append(list(severities))
    if filters.camera_id and filters.camera_id.strip():
        clauses.append("camera_id = %s")
        params.append(filters.camera_id.strip())
    if filters.processed_by and filters.processed_by.strip():
        clauses.append("processed_by = %s")
        params.append(filters.processed_by.strip())

    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    return where, params


def _bounded_recent_limit(value: int) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("recent_limit must be an integer") from exc
    if number < 1:
        raise ValueError("recent_limit must be >= 1")
    return min(number, MAX_RECENT_EVENTS)


def _bounded_bucket_limit(value: int) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("bucket_limit must be an integer") from exc
    if number < 1:
        raise ValueError("bucket_limit must be >= 1")
    return min(number, MAX_BUCKETS)


def _bounded_bucket_interval(value: int) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("bucket_interval_seconds must be an integer") from exc
    if number < 1 or number > MAX_BUCKET_INTERVAL_SECONDS:
        raise ValueError(
            "bucket_interval_seconds must be between 1 and "
            f"{MAX_BUCKET_INTERVAL_SECONDS}"
        )
    return number


def build_event_queries(
    filters: EventFilters,
    *,
    recent_limit: int = MAX_RECENT_EVENTS,
    bucket_interval_seconds: int = 300,
    bucket_limit: int = 288,
) -> tuple[EventQuery, ...]:
    """Build the fixed, parameterized query set used by the dashboard.

    The performance benchmark executes these same query objects.  Keeping one
    definition prevents the benchmark from drifting away from the UI.
    """

    where, params = build_where(filters)
    recent = _bounded_recent_limit(recent_limit)
    bucket_size = _bounded_bucket_interval(bucket_interval_seconds)
    buckets = _bounded_bucket_limit(bucket_limit)

    count_sql = f"SELECT count(*)::bigint FROM events{where}"
    type_sql = (
        "SELECT event_type, count(*)::bigint FROM events"
        f"{where} GROUP BY event_type ORDER BY count(*) DESC, event_type"
    )
    severity_sql = (
        "SELECT severity, count(*)::bigint FROM events"
        f"{where} GROUP BY severity ORDER BY count(*) DESC, severity"
    )
    worker_sql = (
        "SELECT COALESCE(processed_by, '(unprocessed)') AS worker, "
        "count(*)::bigint FROM events"
        f"{where} GROUP BY 1 ORDER BY count(*) DESC, 1 LIMIT %s"
    )
    bucket_sql = (
        "SELECT date_bin(make_interval(secs => %s), detected_at, "
        "TIMESTAMPTZ '2000-01-01 00:00:00+00') AS bucket_start, "
        "count(*)::bigint FROM events"
        f"{where} GROUP BY bucket_start ORDER BY bucket_start DESC LIMIT %s"
    )
    recent_sql = (
        "SELECT event_id::text, camera_id, sequence, event_type, severity, "
        "detected_at, confidence, location, processed_at, processed_by "
        f"FROM events{where} ORDER BY detected_at DESC, event_id DESC LIMIT %s"
    )

    return (
        EventQuery("count", count_sql, tuple(params)),
        EventQuery("by_type", type_sql, tuple(params)),
        EventQuery("by_severity", severity_sql, tuple(params)),
        EventQuery(
            "worker_contribution", worker_sql, (*params, MAX_WORKER_ROWS)
        ),
        EventQuery(
            "buckets", bucket_sql, (bucket_size, *params, buckets + 1)
        ),
        EventQuery("recent", recent_sql, (*params, recent)),
    )


def fetch_event_summary(
    dsn: str,
    filters: EventFilters | None = None,
    *,
    source_label: str = "writer",
    connect_timeout_seconds: float = 3.0,
    statement_timeout_ms: int = 2000,
    recent_limit: int = MAX_RECENT_EVENTS,
    bucket_interval_seconds: int = 300,
    bucket_limit: int = 288,
) -> EventSummary:
    """Read one consistent, bounded summary from a single endpoint.

    No caller can accidentally get writer rows when it asked for a replica:
    the DSN is an explicit argument and this function never substitutes one.
    """

    if not dsn or not dsn.strip():
        raise DatabaseNotConfigured("DATABASE_URL")

    filters = filters or EventFilters()
    queries = {
        query.name: query
        for query in build_event_queries(
            filters,
            recent_limit=recent_limit,
            bucket_interval_seconds=bucket_interval_seconds,
            bucket_limit=bucket_limit,
        )
    }
    recent = _bounded_recent_limit(recent_limit)
    buckets = _bounded_bucket_limit(bucket_limit)
    bucket_size = _bounded_bucket_interval(bucket_interval_seconds)

    try:
        with read_only_connection(
            dsn,
            connect_timeout_seconds=connect_timeout_seconds,
            statement_timeout_ms=statement_timeout_ms,
            application_name="traffic-dashboard-events",
        ) as conn:
            with conn.transaction():
                _configure_transaction(conn, statement_timeout_ms)
                with conn.cursor() as cur:
                    count_query = queries["count"]
                    cur.execute(count_query.sql, count_query.params)
                    row = cur.fetchone()
                    total = int(row[0]) if row else 0

                    type_query = queries["by_type"]
                    cur.execute(type_query.sql, type_query.params)
                    by_type = tuple(
                        EventCount(label=str(label), count=int(count))
                        for label, count in cur.fetchall()
                    )

                    severity_query = queries["by_severity"]
                    cur.execute(severity_query.sql, severity_query.params)
                    by_severity = tuple(
                        EventCount(label=str(label), count=int(count))
                        for label, count in cur.fetchall()
                    )

                    worker_query = queries["worker_contribution"]
                    cur.execute(worker_query.sql, worker_query.params)
                    worker_contribution = tuple(
                        EventCount(label=str(label), count=int(count))
                        for label, count in cur.fetchall()
                    )

                    bucket_query = queries["buckets"]
                    cur.execute(bucket_query.sql, bucket_query.params)
                    bucket_rows = cur.fetchall()
                    truncated = len(bucket_rows) > buckets
                    if truncated:
                        bucket_rows = bucket_rows[:buckets]
                    bucket_values = tuple(
                        DetectedBucket(
                            start=_utc(start),
                            count=int(count),
                        )
                        for start, count in reversed(bucket_rows)
                    )

                    recent_query = queries["recent"]
                    cur.execute(recent_query.sql, recent_query.params)
                    recent_events = tuple(
                        RecentEvent(
                            event_id=str(event_id),
                            camera_id=str(camera_id),
                            sequence=int(sequence),
                            event_type=str(event_type),
                            severity=str(severity),
                            detected_at=_utc(detected_at),
                            confidence=float(confidence),
                            location=location if isinstance(location, dict) else {},
                            processed_at=(
                                _utc(processed_at)
                                if processed_at is not None
                                else None
                            ),
                            processed_by=processed_by,
                        )
                        for (
                            event_id,
                            camera_id,
                            sequence,
                            event_type,
                            severity,
                            detected_at,
                            confidence,
                            location,
                            processed_at,
                            processed_by,
                        ) in cur.fetchall()
                    )

                fetched_at = datetime.now(timezone.utc)
    except DataUnavailable:
        raise
    except Exception as exc:
        raise DataUnavailable(
            "query",
            safe_error_message(exc, dsn),
            error_type=type(exc).__name__,
        ) from None

    return EventSummary(
        total_events=total,
        by_type=by_type,
        by_severity=by_severity,
        buckets=bucket_values,
        worker_contribution=worker_contribution,
        recent_events=recent_events,
        fetched_at=fetched_at,
        source_label=source_label,
        endpoint=endpoint_label(dsn),
        bucket_interval_seconds=bucket_size,
        bucket_limit=buckets,
        bucket_truncated=truncated,
        recent_limit=recent,
    )
