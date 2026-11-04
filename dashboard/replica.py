"""Replica role and replication observations.

A Multi-AZ standby is not a readable endpoint, so the dashboard never treats a
missing READ_DATABASE_URL as a healthy replica with zero lag.  Likewise a
failed reader is never silently replaced by the writer here; the app can offer
an explicit, labelled fallback but this module only reports what it observed.

WAL byte backlog is approximate and only available when both endpoints expose
compatible timelines and LSNs.  Time since the last replayed transaction is
replay age, not reliable lag on an idle system, and is labelled as such.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from .data import (
    DataUnavailable,
    endpoint_label,
    read_only_connection,
    safe_error_message,
)

STATUS_NOT_CONFIGURED = "not_configured"
STATUS_AVAILABLE = "available"
STATUS_UNAVAILABLE = "unavailable"
STATUS_READER_UNAVAILABLE = "reader_unavailable"
STATUS_WRITER_UNAVAILABLE = "writer_unavailable"
STATUS_READER_NOT_REPLICA = "reader_not_replica"
STATUS_WRITER_NOT_PRIMARY = "writer_not_primary"
STATUS_LAG_UNAVAILABLE = "lag_unavailable"


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def parse_lsn(value: Any) -> int | None:
    """Parse PostgreSQL's ``X/Y`` hex LSN into a byte offset."""

    if not isinstance(value, str):
        return None
    parts = value.strip().split("/")
    if len(parts) != 2:
        return None
    try:
        high = int(parts[0], 16)
        low = int(parts[1], 16)
    except ValueError:
        return None
    if high < 0 or low < 0:
        return None
    return (high << 32) + low


@dataclass(frozen=True)
class EndpointObservation:
    label: str
    configured: bool
    reachable: bool
    role: str
    in_recovery: bool | None
    endpoint: str
    observed_at: datetime
    server_version: str | None = None
    current_wal_lsn: str | None = None
    receive_lsn: str | None = None
    replay_lsn: str | None = None
    replay_timestamp: datetime | None = None
    replay_age_seconds: float | None = None
    timeline: int | None = None
    error: str | None = None
    optional_error: str | None = None
    timeline_error: str | None = None

    @property
    def is_replica(self) -> bool:
        return self.in_recovery is True

    @property
    def role_label(self) -> str:
        if self.in_recovery is True:
            return "standby (in recovery)"
        if self.in_recovery is False:
            return "primary (not in recovery)"
        return "role unknown"


@dataclass(frozen=True)
class ReplicaObservation:
    status: str
    detail: str
    writer: EndpointObservation
    reader: EndpointObservation | None
    lag_bytes: int | None
    lag_available: bool
    lag_reason: str | None
    replay_age_seconds: float | None
    writer_sample_at: datetime | None
    reader_sample_at: datetime | None
    fetched_at: datetime

    @property
    def reader_configured(self) -> bool:
        return self.reader is not None and self.reader.configured

    @property
    def lag_label(self) -> str:
        if self.status == STATUS_NOT_CONFIGURED:
            return "not configured / not applicable"
        if self.lag_available and self.lag_bytes is not None:
            return f"approximately {self.lag_bytes:,} bytes"
        return "unavailable"


def _query_one(
    conn: Any,
    statement_timeout_ms: int,
    sql: str,
    params: tuple[Any, ...] = (),
):
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            cur.execute(
                "SELECT set_config('statement_timeout', %s, true)",
                (f"{int(statement_timeout_ms)}ms",),
            )
            cur.execute(sql, params)
            return cur.fetchone()


def _optional_text(row: Any, index: int) -> str | None:
    if row is None or index >= len(row):
        return None
    value = row[index]
    return value if isinstance(value, str) and value else None


def _parse_replay_timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return _utc(value)
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        return _utc(datetime.fromisoformat(text))
    except ValueError:
        return None


def observe_endpoint(
    dsn: str,
    label: str,
    *,
    connect_timeout_seconds: float = 3.0,
    statement_timeout_ms: int = 2000,
) -> EndpointObservation:
    """Observe one endpoint without raising on an unavailable database."""

    observed_now = datetime.now(timezone.utc)
    if not dsn or not dsn.strip():
        return EndpointObservation(
            label=label,
            configured=False,
            reachable=False,
            role="unknown",
            in_recovery=None,
            endpoint="not configured",
            observed_at=observed_now,
        )

    try:
        with read_only_connection(
            dsn,
            connect_timeout_seconds=connect_timeout_seconds,
            statement_timeout_ms=statement_timeout_ms,
            application_name=f"traffic-dashboard-{label}",
        ) as conn:
            try:
                core = _query_one(
                    conn,
                    statement_timeout_ms,
                    "SELECT pg_is_in_recovery(), current_setting('server_version')",
                )
            except Exception as exc:
                return EndpointObservation(
                    label=label,
                    configured=True,
                    reachable=True,
                    role="unknown",
                    in_recovery=None,
                    endpoint=endpoint_label(dsn),
                    observed_at=datetime.now(timezone.utc),
                    error=safe_error_message(exc, dsn),
                )

            in_recovery = bool(core[0]) if core is not None else None
            server_version = str(core[1]) if core and core[1] else None

            optional_error: str | None = None
            current_wal_lsn = receive_lsn = replay_lsn = None
            replay_timestamp = None
            try:
                optional = _query_one(
                    conn,
                    statement_timeout_ms,
                    "SELECT "
                    "CASE WHEN pg_is_in_recovery() "
                    "THEN pg_last_wal_receive_lsn()::text END, "
                    "CASE WHEN pg_is_in_recovery() "
                    "THEN pg_last_wal_replay_lsn()::text END, "
                    "CASE WHEN pg_is_in_recovery() "
                    "THEN pg_last_xact_replay_timestamp()::text END, "
                    "CASE WHEN NOT pg_is_in_recovery() "
                    "THEN pg_current_wal_lsn()::text END",
                )
                receive_lsn = _optional_text(optional, 0)
                replay_lsn = _optional_text(optional, 1)
                replay_timestamp = _parse_replay_timestamp(
                    optional[2] if optional and len(optional) > 2 else None
                )
                current_wal_lsn = _optional_text(optional, 3)
            except Exception as exc:
                optional_error = safe_error_message(exc, dsn)

            timeline: int | None = None
            timeline_error: str | None = None
            try:
                timeline_row = _query_one(
                    conn,
                    statement_timeout_ms,
                    "SELECT timeline_id::text FROM pg_control_checkpoint()",
                )
                if timeline_row and timeline_row[0] is not None:
                    timeline = int(timeline_row[0])
            except Exception as exc:
                timeline_error = safe_error_message(exc, dsn)

            observed_at = datetime.now(timezone.utc)
            replay_age = None
            if replay_timestamp is not None:
                replay_age = max(
                    0.0, (observed_at - replay_timestamp).total_seconds()
                )

            return EndpointObservation(
                label=label,
                configured=True,
                reachable=True,
                role=(
                    "standby"
                    if in_recovery is True
                    else "primary"
                    if in_recovery is False
                    else "unknown"
                ),
                in_recovery=in_recovery,
                endpoint=endpoint_label(dsn),
                observed_at=observed_at,
                server_version=server_version,
                current_wal_lsn=current_wal_lsn,
                receive_lsn=receive_lsn,
                replay_lsn=replay_lsn,
                replay_timestamp=replay_timestamp,
                replay_age_seconds=replay_age,
                timeline=timeline,
                optional_error=optional_error,
                timeline_error=timeline_error,
            )
    except DataUnavailable as exc:
        return EndpointObservation(
            label=label,
            configured=True,
            reachable=False,
            role="unknown",
            in_recovery=None,
            endpoint=endpoint_label(dsn),
            observed_at=datetime.now(timezone.utc),
            error=str(exc),
        )
    except Exception as exc:
        return EndpointObservation(
            label=label,
            configured=True,
            reachable=False,
            role="unknown",
            in_recovery=None,
            endpoint=endpoint_label(dsn),
            observed_at=datetime.now(timezone.utc),
            error=safe_error_message(exc, dsn),
        )


def evaluate_replication(
    writer: EndpointObservation,
    reader: EndpointObservation | None,
    *,
    now: datetime | None = None,
) -> ReplicaObservation:
    """Combine two observations into an honest replica status.

    This pure function is also the unit-test seam for fabricated standby
    observations; the local Compose service has no readable replica.
    """

    observed_now = _utc(now) if now is not None else datetime.now(timezone.utc)
    writer_sample = writer.observed_at if writer.reachable else None
    reader_sample = (
        reader.observed_at if reader is not None and reader.reachable else None
    )

    if reader is None or not reader.configured:
        return ReplicaObservation(
            status=STATUS_NOT_CONFIGURED,
            detail=(
                "READ_DATABASE_URL is not set. Replica monitoring is not "
                "configured / not applicable; no zero-lag claim is made."
            ),
            writer=writer,
            reader=reader,
            lag_bytes=None,
            lag_available=False,
            lag_reason="no read endpoint configured",
            replay_age_seconds=None,
            writer_sample_at=writer_sample,
            reader_sample_at=reader_sample,
            fetched_at=observed_now,
        )

    replay_age = reader.replay_age_seconds

    if not writer.configured:
        return ReplicaObservation(
            status=STATUS_WRITER_UNAVAILABLE,
            detail=(
                "The writer endpoint is not configured; replica reachability "
                "is shown, but WAL backlog cannot be calculated."
            ),
            writer=writer,
            reader=reader,
            lag_bytes=None,
            lag_available=False,
            lag_reason="writer endpoint not configured",
            replay_age_seconds=replay_age,
            writer_sample_at=writer_sample,
            reader_sample_at=reader_sample,
            fetched_at=observed_now,
        )

    if not writer.reachable:
        return ReplicaObservation(
            status=STATUS_WRITER_UNAVAILABLE,
            detail=(
                "The writer endpoint is unreachable; reader role is shown "
                "independently, but WAL backlog cannot be calculated."
            ),
            writer=writer,
            reader=reader,
            lag_bytes=None,
            lag_available=False,
            lag_reason="writer endpoint unreachable",
            replay_age_seconds=replay_age,
            writer_sample_at=writer_sample,
            reader_sample_at=reader_sample,
            fetched_at=observed_now,
        )

    if not reader.reachable:
        return ReplicaObservation(
            status=STATUS_READER_UNAVAILABLE,
            detail=(
                "The read endpoint is unreachable. No writer fallback was "
                "performed by this observation."
            ),
            writer=writer,
            reader=reader,
            lag_bytes=None,
            lag_available=False,
            lag_reason="reader endpoint unreachable",
            replay_age_seconds=None,
            writer_sample_at=writer_sample,
            reader_sample_at=reader_sample,
            fetched_at=observed_now,
        )

    if reader.in_recovery is not True:
        return ReplicaObservation(
            status=STATUS_READER_NOT_REPLICA,
            detail=(
                "The read endpoint is reachable but is not in recovery, so it "
                "is not a standby/read replica. No lag is claimed."
            ),
            writer=writer,
            reader=reader,
            lag_bytes=None,
            lag_available=False,
            lag_reason="reader endpoint is not in recovery",
            replay_age_seconds=replay_age,
            writer_sample_at=writer_sample,
            reader_sample_at=reader_sample,
            fetched_at=observed_now,
        )

    if writer.in_recovery is not False:
        return ReplicaObservation(
            status=STATUS_WRITER_NOT_PRIMARY,
            detail=(
                "The writer endpoint is not a primary (it is in recovery or "
                "its role is unknown); WAL backlog is not comparable."
            ),
            writer=writer,
            reader=reader,
            lag_bytes=None,
            lag_available=False,
            lag_reason="writer endpoint is not a primary",
            replay_age_seconds=replay_age,
            writer_sample_at=writer_sample,
            reader_sample_at=reader_sample,
            fetched_at=observed_now,
        )

    if writer.timeline is None or reader.timeline is None:
        return ReplicaObservation(
            status=STATUS_LAG_UNAVAILABLE,
            detail=(
                "Endpoint roles are known, but a timeline identifier is "
                "unavailable (permission/version); WAL backlog is not claimed."
            ),
            writer=writer,
            reader=reader,
            lag_bytes=None,
            lag_available=False,
            lag_reason="timeline unavailable on one or both endpoints",
            replay_age_seconds=replay_age,
            writer_sample_at=writer_sample,
            reader_sample_at=reader_sample,
            fetched_at=observed_now,
        )

    if writer.timeline != reader.timeline:
        return ReplicaObservation(
            status=STATUS_LAG_UNAVAILABLE,
            detail=(
                "Writer and reader report different timelines, so their LSNs "
                "are not on a compatible timeline. WAL backlog is not claimed."
            ),
            writer=writer,
            reader=reader,
            lag_bytes=None,
            lag_available=False,
            lag_reason=(
                f"timeline mismatch: writer {writer.timeline}, "
                f"reader {reader.timeline}"
            ),
            replay_age_seconds=replay_age,
            writer_sample_at=writer_sample,
            reader_sample_at=reader_sample,
            fetched_at=observed_now,
        )

    writer_lsn = parse_lsn(writer.current_wal_lsn)
    reader_lsn = parse_lsn(reader.replay_lsn)
    if writer_lsn is None or reader_lsn is None:
        return ReplicaObservation(
            status=STATUS_LAG_UNAVAILABLE,
            detail=(
                "A WAL/replay LSN is missing or unparseable (permission or "
                "replication state); WAL backlog is not claimed."
            ),
            writer=writer,
            reader=reader,
            lag_bytes=None,
            lag_available=False,
            lag_reason="WAL/replay LSN unavailable",
            replay_age_seconds=replay_age,
            writer_sample_at=writer_sample,
            reader_sample_at=reader_sample,
            fetched_at=observed_now,
        )

    lag = writer_lsn - reader_lsn
    if lag < 0:
        return ReplicaObservation(
            status=STATUS_LAG_UNAVAILABLE,
            detail=(
                "The reader LSN is ahead of the writer sample, which can "
                "happen during a role/timeline change. No negative lag is "
                "reported."
            ),
            writer=writer,
            reader=reader,
            lag_bytes=None,
            lag_available=False,
            lag_reason="reader LSN ahead of writer sample",
            replay_age_seconds=replay_age,
            writer_sample_at=writer_sample,
            reader_sample_at=reader_sample,
            fetched_at=observed_now,
        )

    return ReplicaObservation(
        status=STATUS_AVAILABLE,
        detail=(
            "Writer is a primary and the reader is a standby on a compatible "
            "timeline. Byte backlog is approximate and is not time-to-visibility."
        ),
        writer=writer,
        reader=reader,
        lag_bytes=lag,
        lag_available=True,
        lag_reason=None,
        replay_age_seconds=replay_age,
        writer_sample_at=writer_sample,
        reader_sample_at=reader_sample,
        fetched_at=observed_now,
    )


def observe_replica(
    writer_dsn: str,
    reader_dsn: str,
    *,
    connect_timeout_seconds: float = 3.0,
    statement_timeout_ms: int = 2000,
    now: datetime | None = None,
) -> ReplicaObservation:
    """Observe writer and reader independently; never substitute one."""

    writer = observe_endpoint(
        writer_dsn,
        "writer",
        connect_timeout_seconds=connect_timeout_seconds,
        statement_timeout_ms=statement_timeout_ms,
    )
    reader: EndpointObservation | None = None
    if reader_dsn and reader_dsn.strip():
        reader = observe_endpoint(
            reader_dsn,
            "reader",
            connect_timeout_seconds=connect_timeout_seconds,
            statement_timeout_ms=statement_timeout_ms,
        )
    return evaluate_replication(writer, reader, now=now)
