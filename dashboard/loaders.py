"""Independent source loaders used by the Streamlit app.

Each loader catches its own failure and returns a result object.  The app can
therefore show a worker panel even when PostgreSQL is down, or event counts
even when the metrics files are missing.  No loader silently substitutes a
different data source.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Generic, TypeVar

from .data import (
    EventFilters,
    EventSummary,
    fetch_event_summary,
    safe_error_message,
)
from .metrics_reader import MetricsSnapshot, read_metrics
from .replica import ReplicaObservation, observe_replica

T = TypeVar("T")


@dataclass(frozen=True)
class LoadResult(Generic[T]):
    name: str
    value: T | None
    error: str | None
    loaded_at: datetime

    @property
    def ok(self) -> bool:
        return self.error is None and self.value is not None


def _now() -> datetime:
    return datetime.now(timezone.utc)


def load_metrics(
    glob_pattern: str,
    *,
    interval_seconds: float,
    stale_after_seconds: float,
    rate_window_seconds: float,
    now: datetime | None = None,
) -> LoadResult[MetricsSnapshot]:
    reference = now or _now()
    try:
        snapshot = read_metrics(
            glob_pattern,
            now=reference,
            interval_seconds=interval_seconds,
            stale_after_seconds=stale_after_seconds,
            rate_window_seconds=rate_window_seconds,
        )
        return LoadResult(
            name="metrics",
            value=snapshot,
            error=None,
            loaded_at=reference,
        )
    except Exception as exc:
        return LoadResult(
            name="metrics",
            value=None,
            error=f"metrics unavailable: {type(exc).__name__}: {exc}",
            loaded_at=reference,
        )


def load_events(
    dsn: str,
    filters: EventFilters,
    *,
    source_label: str,
    connect_timeout_seconds: float,
    statement_timeout_ms: int,
    recent_limit: int,
    bucket_interval_seconds: int,
    bucket_limit: int,
) -> LoadResult[EventSummary]:
    loaded = _now()
    try:
        summary = fetch_event_summary(
            dsn,
            filters,
            source_label=source_label,
            connect_timeout_seconds=connect_timeout_seconds,
            statement_timeout_ms=statement_timeout_ms,
            recent_limit=recent_limit,
            bucket_interval_seconds=bucket_interval_seconds,
            bucket_limit=bucket_limit,
        )
        return LoadResult(
            name="events",
            value=summary,
            error=None,
            loaded_at=summary.fetched_at,
        )
    except Exception as exc:
        return LoadResult(
            name="events",
            value=None,
            error=(
                f"{source_label} events unavailable: "
                f"{safe_error_message(exc, dsn)}"
            ),
            loaded_at=loaded,
        )


def load_replica(
    writer_dsn: str,
    reader_dsn: str,
    *,
    connect_timeout_seconds: float,
    statement_timeout_ms: int,
    now: datetime | None = None,
) -> LoadResult[ReplicaObservation]:
    loaded = now or _now()
    try:
        observation = observe_replica(
            writer_dsn,
            reader_dsn,
            connect_timeout_seconds=connect_timeout_seconds,
            statement_timeout_ms=statement_timeout_ms,
            now=loaded,
        )
        return LoadResult(
            name="replica",
            value=observation,
            error=None,
            loaded_at=loaded,
        )
    except Exception as exc:
        return LoadResult(
            name="replica",
            value=None,
            error=(
                "replica observation failed: "
                f"{safe_error_message(exc, writer_dsn, reader_dsn)}"
            ),
            loaded_at=loaded,
        )
