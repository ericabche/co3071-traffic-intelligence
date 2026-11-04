"""Local Streamlit dashboard: layout, controls, refresh and error display.

The data/metrics/replica modules do the work and are independently testable.
This file only decides what to show.  It uses the pinned Streamlit version's
``st.fragment(run_every=...)`` for timed refresh rather than a busy loop.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import streamlit as st

from dashboard.data import EVENT_TYPES, SEVERITIES, EventFilters, endpoint_label
from dashboard.loaders import LoadResult, load_events, load_metrics, load_replica
from dashboard.metrics_reader import (
    STATE_ACTIVE,
    MetricsSnapshot,
    WorkerMetrics,
)
from dashboard.replica import (
    STATUS_AVAILABLE,
    STATUS_NOT_CONFIGURED,
    EndpointObservation,
    ReplicaObservation,
)
from dashboard.settings import DashboardSettings

st.set_page_config(
    page_title="Traffic Intelligence — storage dashboard",
    page_icon="🚦",
    layout="wide",
)

SETTINGS: DashboardSettings | None
SETTINGS_ERROR: str | None
try:
    SETTINGS = DashboardSettings.from_env()
    SETTINGS_ERROR = None
except Exception as exc:  # configuration errors are shown, not hidden
    SETTINGS = None
    SETTINGS_ERROR = f"{type(exc).__name__}: {exc}"


@dataclass(frozen=True)
class ViewOptions:
    filters: EventFilters
    read_choice: str
    allow_writer_fallback: bool


def _fmt_datetime(value: datetime | None) -> str:
    if value is None:
        return "unknown"
    return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def _fmt_age(value: float | None) -> str:
    if value is None:
        return "unknown"
    if value < 120:
        return f"{value:.1f}s"
    return f"{value / 60.0:.1f}m"


def _fmt_rate(value: float | None) -> str:
    if value is None:
        return "unknown"
    return f"{value:.2f}/s"


def _fmt_ratio(value: float | None) -> str:
    if value is None:
        return "unknown"
    return f"{value * 100.0:.1f}%"


def _partition_text(worker: WorkerMetrics) -> str:
    if not worker.partitions:
        return "none / unknown"
    return ", ".join(str(part) for part in worker.partitions)


def _worker_rows(snapshot: MetricsSnapshot) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for worker in snapshot.workers:
        rows.append(
            {
                "Worker": worker.source,
                "State": worker.state,
                "Last seen (UTC)": _fmt_datetime(worker.last_seen),
                "Last sample age": _fmt_age(worker.last_sample_age_seconds),
                "Strategy": worker.strategy or "unknown",
                "Current partitions": _partition_text(worker),
                "Processed attempts/s": _fmt_rate(worker.processed_per_second),
                "Suppressed duplicates/s": _fmt_rate(
                    worker.duplicates_per_second
                ),
                "Suppressed / processed": _fmt_ratio(
                    worker.suppressed_duplicate_ratio
                ),
                "Samples": worker.sample_count,
            }
        )
    return rows


def _render_sidebar(settings: DashboardSettings) -> ViewOptions:
    st.sidebar.header("Data sources")
    st.sidebar.caption(f"Writer: {endpoint_label(settings.database_url)}")
    if settings.reader_configured:
        st.sidebar.caption(
            f"Reader: {endpoint_label(settings.read_database_url)}"
        )
    else:
        st.sidebar.warning(
            "READ_DATABASE_URL is not set. Replica monitoring is not "
            "configured / not applicable; no zero-lag claim is made."
        )

    if settings.metrics_glob:
        st.sidebar.caption(f"Metrics glob: {settings.metrics_glob}")
    else:
        st.sidebar.warning("METRICS_GLOB is not set; worker health is unknown.")
    st.sidebar.caption(
        f"Timed refresh every {settings.refresh_seconds:g}s "
        f"(cache TTL {settings.cache_ttl_seconds:g}s)."
    )

    st.sidebar.header("Event filters")
    preset = st.sidebar.selectbox(
        "Detected within",
        (
            "Last 15 minutes",
            "Last hour",
            "Last 24 hours",
            "All time",
        ),
        index=2,
    )
    anchor = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    presets = {
        "Last 15 minutes": anchor - timedelta(minutes=15),
        "Last hour": anchor - timedelta(hours=1),
        "Last 24 hours": anchor - timedelta(hours=24),
        "All time": None,
    }
    since = presets[preset]

    event_types = st.sidebar.multiselect(
        "Event type",
        EVENT_TYPES,
        help="Empty means all event types.",
    )
    severities = st.sidebar.multiselect(
        "Severity",
        SEVERITIES,
        help="Empty means all severities.",
    )
    camera_id = st.sidebar.text_input(
        "Camera ID (exact)",
        help="Exact match; leave blank for all cameras.",
    ).strip()
    processed_by = st.sidebar.text_input(
        "processed_by (exact)",
        help="Exact match on the historical worker stamp; leave blank for all.",
    ).strip()

    st.sidebar.header("Event read endpoint")
    if settings.reader_configured:
        choice = st.sidebar.radio(
            "Read events from",
            ("Replica (read-only)", "Writer (explicit)"),
            index=0,
            help=(
                "Replica is the default when READ_DATABASE_URL is set. "
                "A failed replica is not silently replaced by the writer."
            ),
        )
        read_choice = "replica" if choice.startswith("Replica") else "writer"
        allow_fallback = st.sidebar.checkbox(
            "If the replica fails, explicitly fall back to writer",
            value=False,
            help=(
                "Off by default. When enabled, a writer result is labelled as "
                "an explicit fallback, not replica data."
            ),
        )
    else:
        st.sidebar.caption(
            "No read endpoint is configured; event reads use the writer only."
        )
        read_choice = "writer"
        allow_fallback = False

    return ViewOptions(
        filters=EventFilters(
            since=since,
            until=None,
            event_types=tuple(event_types),
            severities=tuple(severities),
            camera_id=camera_id or None,
            processed_by=processed_by or None,
        ),
        read_choice=read_choice,
        allow_writer_fallback=allow_fallback,
    )


if SETTINGS is not None:

    @st.cache_data(
        ttl=SETTINGS.cache_ttl_seconds,
        max_entries=32,
        show_spinner=False,
    )
    def _cached_metrics(
        glob_pattern: str,
        interval_seconds: float,
        stale_after_seconds: float,
        rate_window_seconds: float,
    ) -> LoadResult[MetricsSnapshot]:
        return load_metrics(
            glob_pattern,
            interval_seconds=interval_seconds,
            stale_after_seconds=stale_after_seconds,
            rate_window_seconds=rate_window_seconds,
        )

    @st.cache_data(
        ttl=SETTINGS.cache_ttl_seconds,
        max_entries=64,
        show_spinner=False,
    )
    def _cached_events(
        dsn: str,
        filters: EventFilters,
        source_label: str,
        connect_timeout_seconds: float,
        statement_timeout_ms: int,
        recent_limit: int,
        bucket_interval_seconds: int,
        bucket_limit: int,
    ):
        return load_events(
            dsn,
            filters,
            source_label=source_label,
            connect_timeout_seconds=connect_timeout_seconds,
            statement_timeout_ms=statement_timeout_ms,
            recent_limit=recent_limit,
            bucket_interval_seconds=bucket_interval_seconds,
            bucket_limit=bucket_limit,
        )

    @st.cache_data(
        ttl=SETTINGS.cache_ttl_seconds,
        max_entries=16,
        show_spinner=False,
    )
    def _cached_replica(
        writer_dsn: str,
        reader_dsn: str,
        connect_timeout_seconds: float,
        statement_timeout_ms: int,
    ):
        return load_replica(
            writer_dsn,
            reader_dsn,
            connect_timeout_seconds=connect_timeout_seconds,
            statement_timeout_ms=statement_timeout_ms,
        )


def _events_for_view(
    settings: DashboardSettings,
    view: ViewOptions,
):
    if view.read_choice == "replica":
        result = _cached_events(
            settings.read_database_url,
            view.filters,
            "replica",
            settings.connect_timeout_seconds,
            settings.statement_timeout_ms,
            settings.recent_event_limit,
            settings.bucket_interval_seconds,
            settings.bucket_limit,
        )
        if not result.ok and view.allow_writer_fallback:
            if settings.writer_configured:
                fallback = _cached_events(
                    settings.database_url,
                    view.filters,
                    "writer (EXPLICIT FALLBACK: replica unavailable)",
                    settings.connect_timeout_seconds,
                    settings.statement_timeout_ms,
                    settings.recent_event_limit,
                    settings.bucket_interval_seconds,
                    settings.bucket_limit,
                )
                if fallback.ok:
                    st.warning(
                        "Replica read failed; showing writer rows because the "
                        "explicit fallback is enabled. This is not replica data."
                    )
                    return fallback
                st.error(f"Replica read failed: {result.error}")
                st.error(f"Writer fallback also failed: {fallback.error}")
                return result
        return result

    label = (
        "writer (explicit selection)"
        if settings.reader_configured
        else "writer (no read endpoint configured)"
    )
    return _cached_events(
        settings.database_url,
        view.filters,
        label,
        settings.connect_timeout_seconds,
        settings.statement_timeout_ms,
        settings.recent_event_limit,
        settings.bucket_interval_seconds,
        settings.bucket_limit,
    )


def _render_worker_panel(
    result: LoadResult[MetricsSnapshot],
) -> None:
    st.subheader("Worker health")
    if not result.ok:
        st.error(result.error or "worker metrics unavailable")
        return

    snapshot = result.value
    assert snapshot is not None
    latest_file = snapshot.latest_file_modified_at
    st.caption(
        f"Metrics fetched {_fmt_datetime(snapshot.fetched_at)} · "
        f"{len(snapshot.files)} file(s) · latest file mtime "
        f"{_fmt_datetime(latest_file)} · warnings {snapshot.warning_count}"
    )
    st.caption(
        "Health comes from recent metrics records, not historical "
        "processed_by rows. A stale file means no recent heartbeat; it does "
        "not prove the worker crashed."
    )

    if not snapshot.workers:
        st.info(
            "No worker metrics found for this METRICS_GLOB. Worker state is "
            "unknown (not 'healthy')."
        )
    else:
        st.dataframe(
            pd.DataFrame(_worker_rows(snapshot)),
            hide_index=True,
            width="stretch",
        )
        st.caption(
            "Processed attempts/s includes suppressed duplicate writes; it is "
            "not the number of new database rows. Rates combine interval "
            "*_total counts over a shared window because each *_total resets "
            "on the next sample."
        )
        for worker in snapshot.workers:
            if worker.state != STATE_ACTIVE:
                st.caption(f"{worker.source}: {worker.state_detail}")

    if snapshot.files:
        file_lines = []
        for info in snapshot.files:
            file_lines.append(
                f"{Path(info.path).name}: {info.records} record(s), "
                f"{info.warnings} warning(s), mtime "
                f"{_fmt_datetime(info.modified_at)}"
            )
        st.caption("Files — " + " | ".join(file_lines))
    st.caption(
        "Transport limitation: this panel reads local JSONL files only. AWS "
        "worker files must be copied or synchronized locally by the operator; "
        "the repository has no remote metrics transport."
    )

    if snapshot.warning_count:
        with st.expander(f"Metrics parse warnings ({snapshot.warning_count})"):
            for warning in snapshot.warnings[:100]:
                st.text(warning.display())
            if snapshot.warning_count > 100:
                st.caption(
                    f"{snapshot.warning_count - 100} additional warning(s) "
                    "not shown."
                )


def _render_event_panel(
    result: LoadResult,
    view: ViewOptions,
) -> None:
    st.subheader("Stored events")
    if not result.ok:
        st.error(result.error or "event data unavailable")
        if view.read_choice == "replica" and not view.allow_writer_fallback:
            st.info(
                "A failed replica is not replaced by writer reads automatically. "
                "Enable the explicit writer fallback in the sidebar if that is "
                "what you want, and note that the result will be labelled as "
                "writer data."
            )
        return

    summary = result.value
    assert summary is not None
    st.caption(
        f"Source: {summary.source_label} · endpoint: {summary.endpoint} · "
        f"fetched {_fmt_datetime(summary.fetched_at)}"
    )
    st.metric("Stored events (matching filters)", f"{summary.total_events:,}")
    st.caption(
        "Stored rows, not processed attempts. Worker 'processed' counts "
        "handled attempts including suppressed duplicate writes."
    )

    left, right = st.columns(2)
    with left:
        st.markdown("**By event type**")
        if summary.by_type:
            st.dataframe(
                pd.DataFrame(
                    [
                        {"Event type": row.label, "Stored events": row.count}
                        for row in summary.by_type
                    ]
                ),
                hide_index=True,
                width="stretch",
            )
        else:
            st.caption("No matching rows.")
    with right:
        st.markdown("**By severity**")
        if summary.by_severity:
            st.dataframe(
                pd.DataFrame(
                    [
                        {"Severity": row.label, "Stored events": row.count}
                        for row in summary.by_severity
                    ]
                ),
                hide_index=True,
                width="stretch",
            )
        else:
            st.caption("No matching rows.")

    st.markdown("**Detected-time buckets (UTC)**")
    if summary.buckets:
        bucket_frame = pd.DataFrame(
            [
                {
                    "Detected bucket (UTC)": bucket.start,
                    "Stored events": bucket.count,
                }
                for bucket in summary.buckets
            ]
        )
        st.bar_chart(
            bucket_frame,
            x="Detected bucket (UTC)",
            y="Stored events",
        )
        st.caption(
            f"{summary.bucket_interval_seconds}s buckets, at most "
            f"{summary.bucket_limit} buckets"
            + (" (older buckets omitted)" if summary.bucket_truncated else "")
            + "."
        )
    else:
        st.caption("No matching detected-time buckets.")

    st.markdown("**Stored rows by processed_by (historical)**")
    if summary.worker_contribution:
        st.dataframe(
            pd.DataFrame(
                [
                    {"processed_by": row.label, "Stored events": row.count}
                    for row in summary.worker_contribution
                ]
            ),
            hide_index=True,
            width="stretch",
        )
        st.caption(
            "This is a historical row stamp, not worker health. Use the worker "
            "panel above for freshness and state."
        )
    else:
        st.caption("No matching rows.")

    st.markdown("**Recent stored events**")
    if summary.recent_events:
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "Detected at (UTC)": _fmt_datetime(event.detected_at),
                        "Camera": event.camera_id,
                        "Sequence": event.sequence,
                        "Type": event.event_type,
                        "Severity": event.severity,
                        "Confidence": event.confidence,
                        "Processed at (UTC)": _fmt_datetime(event.processed_at),
                        "processed_by": event.processed_by or "(unprocessed)",
                    }
                    for event in summary.recent_events
                ]
            ),
            hide_index=True,
            width="stretch",
        )
        st.caption(
            f"Latest {len(summary.recent_events)} row(s), bounded to at most "
            f"{summary.recent_limit}. Filters are parameterized; the full table "
            "is never transferred to pandas."
        )
    else:
        st.caption("No matching rows.")


def _render_endpoint_card(observation: EndpointObservation) -> None:
    st.markdown(f"**{observation.label.title()} endpoint**")
    st.write(f"Endpoint: `{observation.endpoint}`")
    if not observation.configured:
        st.info("Not configured.")
        return
    st.write(
        f"Reachable: {'yes' if observation.reachable else 'no'} · "
        f"Role: {observation.role_label}"
    )
    if observation.server_version:
        st.caption(f"PostgreSQL {observation.server_version}")
    if observation.timeline is not None:
        st.caption(f"Timeline: {observation.timeline}")
    st.caption(f"Sampled {_fmt_datetime(observation.observed_at)}")
    if observation.error:
        st.error(f"Observation error: {observation.error}")
    if observation.optional_error:
        st.warning(
            "Optional WAL/replay fields unavailable: "
            f"{observation.optional_error}"
        )
    if observation.timeline_error:
        st.caption(
            "Timeline identifier unavailable (permission/version): "
            f"{observation.timeline_error}"
        )


def _render_replica_panel(
    result: LoadResult[ReplicaObservation],
) -> None:
    st.subheader("Replica / read endpoint")
    if not result.ok:
        st.error(result.error or "replica observation unavailable")
        return

    observation = result.value
    assert observation is not None
    if observation.status == STATUS_NOT_CONFIGURED:
        st.info(
            "Replica monitoring: NOT CONFIGURED / NOT APPLICABLE. "
            "READ_DATABASE_URL is not set, so no replica health or zero-lag "
            "claim is made."
        )
        _render_endpoint_card(observation.writer)
        return

    left, right = st.columns(2)
    with left:
        _render_endpoint_card(observation.writer)
    with right:
        if observation.reader is not None:
            _render_endpoint_card(observation.reader)
        else:
            st.info("Read endpoint not configured.")

    if observation.lag_available and observation.lag_bytes is not None:
        st.metric(
            "Approximate WAL byte backlog",
            f"{observation.lag_bytes:,} bytes",
        )
    else:
        st.metric("Approximate WAL byte backlog", "unavailable")
        st.caption(f"Reason: {observation.lag_reason or 'unknown'}")

    if observation.replay_age_seconds is not None:
        st.metric(
            "Replay age",
            _fmt_age(observation.replay_age_seconds),
            help=(
                "Time since pg_last_xact_replay_timestamp(). This is replay "
                "age, not reliable lag on an idle system."
            ),
        )
    else:
        st.caption(
            "Replay age: unavailable (no replayed-transaction timestamp)."
        )

    if observation.status == STATUS_AVAILABLE:
        st.info(observation.detail)
    else:
        st.warning(observation.detail)

    st.caption(
        f"Writer sample {_fmt_datetime(observation.writer_sample_at)} · "
        f"reader sample {_fmt_datetime(observation.reader_sample_at)} · "
        f"observed {_fmt_datetime(observation.fetched_at)}. Byte backlog is "
        "approximate; actual time-to-visibility requires acknowledged probe "
        "events (P3-06), not this panel."
    )


def _render_dashboard(settings: DashboardSettings) -> None:
    view = _render_sidebar(settings)
    metrics_result = _cached_metrics(
        settings.metrics_glob,
        settings.metrics_interval_seconds,
        settings.stale_after_seconds,
        settings.rate_window_seconds,
    )
    events_result = _events_for_view(settings, view)
    replica_result = _cached_replica(
        settings.database_url,
        settings.read_database_url,
        settings.connect_timeout_seconds,
        settings.statement_timeout_ms,
    )

    _render_worker_panel(metrics_result)
    _render_event_panel(events_result, view)
    _render_replica_panel(replica_result)


if SETTINGS is not None:
    _render_fragment = st.fragment(run_every=SETTINGS.refresh_seconds)(
        _render_dashboard
    )
else:
    _render_fragment = None


def main() -> None:
    st.title("Traffic Intelligence — storage dashboard")
    st.caption(
        "Local, read-only view of worker metrics, stored events and the "
        "configured read endpoint. No AWS access is performed by this page."
    )
    if SETTINGS_ERROR is not None:
        st.error(f"Dashboard configuration error: {SETTINGS_ERROR}")
        return
    assert SETTINGS is not None and _render_fragment is not None
    _render_fragment(SETTINGS)


if __name__ == "__main__":
    main()
