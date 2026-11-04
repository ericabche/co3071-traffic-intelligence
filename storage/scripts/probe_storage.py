#!/usr/bin/env python3
"""Probe acknowledged storage writes and optional replica visibility.

The probe uses the same ``PostgresSink`` as the worker, but it is an explicit
probe-level retry loop: after a failed call it keeps the same event ID and
sequence and tries again at a bounded interval until the overall deadline.
That is not a change to the sink's one-reconnect/one-retry contract and is not
proof that a worker would retry.

Raw JSONL records use UTC timestamps for cross-system correlation and
monotonic durations for local intervals.  ``processed_at`` is set before the
sink call, so it is not a database commit time; ``acknowledged_at`` is the
client-observed write result.

The probe row namespace defaults to ``probe-<run-id>`` so application loss
comparisons can exclude it.  Errors and endpoint labels are redacted.

Usage:
    PYTHONPATH=app:. python -m storage.scripts.probe_storage \
        --database-url postgresql://postgres:traffic@localhost:5432/traffic_probe \
        --run-id <run-id> --interval-seconds 0.5 --duration-seconds 20 \
        --output runs/<run-id>/probe.jsonl

Local failure rehearsal (no AWS):
    ... --action-after-seconds 5 --action-command "docker compose restart postgres"

``--action-command`` executes a local operator command in a background thread
and records ``action_requested``/``action_completed`` markers.  Do not use it
for an AWS action without the G2 approval; AWS-dependent conclusions remain
pending.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

from storage.scripts.util import dsn_label, redact_text, safe_error, utc_now


class ProbeError(RuntimeError):
    """The probe could not start or the supplied settings are unusable."""


def _load_app_modules():
    try:
        from events.schema import TrafficEvent
        from worker.sink import PostgresSink
    except ImportError as exc:  # pragma: no cover - environment dependent
        raise ProbeError(
            "probe_storage requires the application modules; run with "
            "PYTHONPATH=app:. from the repository root"
        ) from exc
    return TrafficEvent, PostgresSink


def _load_psycopg():
    try:
        import psycopg
    except ImportError as exc:  # pragma: no cover - environment dependent
        raise ProbeError(
            "probe_storage requires psycopg; install app/requirements.txt"
        ) from exc
    return psycopg


def categorize_error(exc: BaseException) -> str:
    """Map a failure to a stable, credential-free category."""

    name = type(exc).__name__
    text = str(exc).lower()
    if name == "SinkClosedError":
        return "closed"
    if name == "StorageConfigurationError":
        return "configuration"
    if name in {"TimeoutError", "QueryCanceled"} or "timeout" in text or "timed out" in text:
        return "timeout"
    if name in {"OperationalError", "InterfaceError"}:
        return "operational"
    if name in {"IntegrityError", "DataError", "ProgrammingError"}:
        return "database"
    return name or "other"


def _conninfo(dsn: str, *, connect_timeout: int = 3, statement_timeout_ms: int = 2000) -> str:
    psycopg = _load_psycopg()
    from psycopg.conninfo import conninfo_to_dict, make_conninfo

    try:
        params = conninfo_to_dict(dsn.strip())
    except Exception as exc:
        raise ProbeError(
            f"invalid database URL ({type(exc).__name__})"
        ) from None
    params.setdefault("connect_timeout", str(connect_timeout))
    params.setdefault("application_name", "traffic-storage-probe")
    existing = str(params.get("options", "")).strip()
    params["options"] = " ".join(
        part
        for part in (
            existing,
            f"-c statement_timeout={int(statement_timeout_ms)}",
            "-c default_transaction_read_only=on",
        )
        if part
    )
    return make_conninfo(**params)


def observe_endpoint(
    dsn: str,
    label: str,
    *,
    connect_timeout: int = 3,
    statement_timeout_ms: int = 2000,
) -> dict[str, Any]:
    """Read role/lag observations without leaking the DSN."""

    result: dict[str, Any] = {
        "endpoint": label,
        "configured": bool(dsn and dsn.strip()),
        "observed_at": utc_now(),
        "reachable": False,
        "role": None,
        "server_version": None,
        "lsn": None,
        "replay_age_seconds": None,
        "error": None,
        "optional_error": None,
    }
    if not result["configured"]:
        result["error"] = "not configured"
        return result

    psycopg = _load_psycopg()
    try:
        conn = psycopg.connect(
            _conninfo(
                dsn,
                connect_timeout=connect_timeout,
                statement_timeout_ms=statement_timeout_ms,
            ),
            autocommit=True,
        )
    except Exception as exc:
        result["error"] = safe_error(exc, dsn)
        return result

    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pg_is_in_recovery(), current_setting('server_version')"
            )
            row = cur.fetchone()
            if row:
                result["reachable"] = True
                result["role"] = "replica" if row[0] else "primary"
                result["server_version"] = str(row[1])
            cur.execute(
                "SELECT CASE WHEN pg_is_in_recovery() "
                "THEN pg_last_wal_replay_lsn()::text "
                "ELSE pg_current_wal_lsn()::text END"
            )
            row = cur.fetchone()
            if row:
                result["lsn"] = row[0]
            if result["role"] == "replica":
                cur.execute(
                    "SELECT extract(epoch FROM "
                    "(now() - pg_last_xact_replay_timestamp()))"
                )
                row = cur.fetchone()
                if row and row[0] is not None:
                    result["replay_age_seconds"] = float(row[0])
    except Exception as exc:
        # Role may have been read before an optional LSN/permission failure.
        if result["reachable"]:
            result["optional_error"] = safe_error(exc, dsn)
        else:
            result["error"] = safe_error(exc, dsn)
    finally:
        try:
            conn.close()
        except Exception:
            pass
    return result


class ReaderObserver:
    """Poll a configured read endpoint for an acknowledged probe event ID."""

    def __init__(
        self,
        dsn: str,
        *,
        visibility_timeout_seconds: float = 5.0,
        poll_interval_seconds: float = 0.25,
        connect_timeout: int = 3,
        statement_timeout_ms: int = 2000,
    ) -> None:
        if not dsn or not dsn.strip():
            raise ValueError("reader DSN must not be empty")
        if visibility_timeout_seconds <= 0:
            raise ValueError("visibility_timeout_seconds must be > 0")
        self.dsn = dsn
        self.visibility_timeout_seconds = visibility_timeout_seconds
        self.poll_interval_seconds = poll_interval_seconds
        self.connect_timeout = connect_timeout
        self.statement_timeout_ms = statement_timeout_ms
        self.endpoint = dsn_label(dsn)

    def _query_once(self, event_id: str) -> bool:
        psycopg = _load_psycopg()
        conn = psycopg.connect(
            _conninfo(
                self.dsn,
                connect_timeout=self.connect_timeout,
                statement_timeout_ms=self.statement_timeout_ms,
            ),
            autocommit=True,
        )
        try:
            conn.read_only = True
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT 1 FROM events WHERE event_id = %s::uuid",
                    (event_id,),
                )
                return cur.fetchone() is not None
        finally:
            try:
                conn.close()
            except Exception:
                pass

    def observe(
        self,
        event_id: str,
        *,
        acknowledged_at: str,
        acknowledged_mono: float,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> dict[str, Any]:
        start = clock()
        deadline = start + self.visibility_timeout_seconds
        attempts = 0
        last_error: str | None = None
        last_error_category: str | None = None
        while True:
            attempts += 1
            try:
                found = self._query_once(event_id)
                if found:
                    return {
                        "endpoint": self.endpoint,
                        "configured": True,
                        "available": True,
                        "found": True,
                        "probe_event_id": event_id,
                        "acknowledged_at": acknowledged_at,
                        "checked_at": utc_now(),
                        "attempts": attempts,
                        "visibility_delay_seconds": round(
                            clock() - acknowledged_mono, 6
                        ),
                        "error_category": None,
                        "error": None,
                    }
            except Exception as exc:
                last_error = safe_error(exc, self.dsn)
                last_error_category = categorize_error(exc)

            remaining = deadline - clock()
            if remaining <= 0:
                return {
                    "endpoint": self.endpoint,
                    "configured": True,
                    "available": last_error is None,
                    "found": False,
                    "probe_event_id": event_id,
                    "acknowledged_at": acknowledged_at,
                    "checked_at": utc_now(),
                    "attempts": attempts,
                    "visibility_delay_seconds": None,
                    "error_category": last_error_category,
                    "error": last_error or "not visible before the timeout",
                }
            sleep(min(self.poll_interval_seconds, remaining))


class ProbeRunner:
    """Testable probe loop; the sink, clock and emitter are injectable."""

    def __init__(
        self,
        sink: Any,
        *,
        run_id: str,
        interval_seconds: float = 1.0,
        duration_seconds: float = 30.0,
        reader: ReaderObserver | None = None,
        emit: Callable[[dict[str, Any]], None] | None = None,
        camera_prefix: str | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        should_continue: Callable[[], bool] | None = None,
        TrafficEvent: Any | None = None,
        redact_dsns: Sequence[str] = (),
    ) -> None:
        if not run_id.strip():
            raise ValueError("run_id must not be empty")
        if interval_seconds < 0:
            raise ValueError("interval_seconds must be >= 0")
        if duration_seconds <= 0:
            raise ValueError("duration_seconds must be > 0")
        if TrafficEvent is None:
            TrafficEvent, _ = _load_app_modules()
        self.sink = sink
        self.run_id = run_id.strip()
        self.interval_seconds = interval_seconds
        self.duration_seconds = duration_seconds
        self.reader = reader
        self.camera_prefix = camera_prefix or f"probe-{self.run_id}"
        self.clock = clock
        self.sleep = sleep
        self.should_continue = should_continue or (lambda: True)
        self._TrafficEvent = TrafficEvent
        self._emit = emit
        self._redact_dsns = tuple(dsn for dsn in redact_dsns if dsn)
        self._lock = threading.Lock()
        self.records: list[dict[str, Any]] = []

    def record(self, kind: str, **fields: Any) -> None:
        record = {
            "ts": utc_now(),
            "run_id": self.run_id,
            "kind": kind,
            **fields,
        }
        with self._lock:
            self.records.append(record)
            if self._emit is not None:
                self._emit(record)

    def _new_event(self, sequence: int):
        event = self._TrafficEvent.new(
            camera_id=self.camera_prefix,
            sequence=sequence,
            event_type="overspeeding",
            severity="low",
            # Deterministic valid values; the probe measures storage, not the
            # generator distribution.
            confidence=1.0,
            location={"probe": True},
        )
        event.processed_at = utc_now()
        event.processed_by = f"probe-{self.run_id}"
        return event

    def run(self) -> dict[str, Any]:
        started = self.clock()
        deadline = started + self.duration_seconds
        event = None
        event_created_at: str | None = None
        event_created_mono: float | None = None
        sequence = 0
        attempt = 0
        attempts = 0
        acknowledged = 0
        inserted = 0
        duplicates = 0
        failed_attempts = 0
        error_categories: dict[str, int] = {}

        self.record(
            "probe_started",
            camera_prefix=self.camera_prefix,
            interval_seconds=self.interval_seconds,
            duration_seconds=self.duration_seconds,
            reader_configured=self.reader is not None,
            reader_endpoint=self.reader.endpoint if self.reader else None,
            started_monotonic_seconds=0.0,
        )

        while self.should_continue() and self.clock() < deadline:
            if event is None:
                sequence += 1
                event = self._new_event(sequence)
                event_created_at = event.processed_at
                event_created_mono = self.clock()
                attempt = 0

            attempt += 1
            attempts += 1
            attempt_started_mono = self.clock()
            attempt_started_at = utc_now()
            inserted_result = False
            error_category: str | None = None
            error_text: str | None = None
            try:
                inserted_result = bool(self.sink.write(event))
                outcome = "inserted" if inserted_result else "duplicate"
            except Exception as exc:
                outcome = "error"
                error_category = categorize_error(exc)
                error_text = safe_error(exc, *self._redact_dsns)
                error_categories[error_category] = (
                    error_categories.get(error_category, 0) + 1
                )

            elapsed = self.clock() - attempt_started_mono
            self.record(
                "write_attempt",
                probe_event_id=event.event_id,
                sequence=event.sequence,
                attempt=attempt,
                event_created_at=event_created_at,
                started_at=attempt_started_at,
                elapsed_seconds=round(elapsed, 6),
                monotonic_elapsed_seconds=round(
                    attempt_started_mono - started, 6
                ),
                outcome=outcome,
                error_category=error_category,
                error=error_text,
            )

            if outcome == "error":
                failed_attempts += 1
                # Keep the same event ID and sequence pending; the probe-level
                # retry is what survives an outage that outlasts the sink's
                # one reconnect/one insert retry.
            else:
                acknowledged += 1
                if inserted_result:
                    inserted += 1
                else:
                    duplicates += 1
                acknowledged_at = utc_now()
                acknowledged_mono = self.clock()
                self.record(
                    "write_acknowledged",
                    probe_event_id=event.event_id,
                    sequence=event.sequence,
                    attempt=attempt,
                    outcome=outcome,
                    acknowledged_at=acknowledged_at,
                    monotonic_elapsed_seconds=round(
                        acknowledged_mono - started, 6
                    ),
                    elapsed_since_created_seconds=round(
                        acknowledged_mono - (event_created_mono or acknowledged_mono),
                        6,
                    ),
                    processed_at=event.processed_at,
                    processed_by=event.processed_by,
                )
                if self.reader is not None:
                    visibility = self.reader.observe(
                        event.event_id,
                        acknowledged_at=acknowledged_at,
                        acknowledged_mono=acknowledged_mono,
                        clock=self.clock,
                        sleep=self.sleep,
                    )
                else:
                    visibility = {
                        "endpoint": None,
                        "configured": False,
                        "available": False,
                        "found": False,
                        "probe_event_id": event.event_id,
                        "acknowledged_at": acknowledged_at,
                        "visibility_delay_seconds": None,
                        "error_category": None,
                        "error": (
                            "READ_DATABASE_URL is not configured; replica "
                            "visibility is unavailable, not zero lag"
                        ),
                    }
                self.record("replica_visibility", **visibility)
                event = None
                event_created_at = None
                event_created_mono = None

            remaining = deadline - self.clock()
            if remaining <= 0:
                break
            if self.interval_seconds > 0:
                self.sleep(min(self.interval_seconds, remaining))

        pending_event_id = event.event_id if event is not None else None
        if pending_event_id is not None:
            self.record(
                "probe_pending",
                probe_event_id=pending_event_id,
                sequence=event.sequence,
                attempts=attempt,
            )

        summary = {
            "run_id": self.run_id,
            "camera_prefix": self.camera_prefix,
            "started_monotonic": started,
            "wall_duration_seconds": round(self.clock() - started, 6),
            "attempts": attempts,
            "acknowledged": acknowledged,
            "inserted": inserted,
            "duplicates": duplicates,
            "failed_attempts": failed_attempts,
            "error_categories": dict(sorted(error_categories.items())),
            "pending_event_id": pending_event_id,
            "reader_configured": self.reader is not None,
        }
        self.record("probe_stopped", **summary)
        return summary


def summarize_probe_records(records: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Summarize raw probe records for the report without inventing values."""

    def epoch(value: Any) -> float | None:
        if not isinstance(value, str):
            return None
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()

    attempts = [r for r in records if r.get("kind") == "write_attempt"]
    acknowledged = [r for r in records if r.get("kind") == "write_acknowledged"]
    visibility = [r for r in records if r.get("kind") == "replica_visibility"]
    action_requested = next(
        (r for r in records if r.get("kind") == "action_requested"), None
    )
    action_completed = next(
        (r for r in records if r.get("kind") == "action_completed"), None
    )
    stopped = next((r for r in records if r.get("kind") == "probe_stopped"), None)

    per_event: dict[str, int] = {}
    for record in attempts:
        event_id = str(record.get("probe_event_id"))
        per_event[event_id] = per_event.get(event_id, 0) + 1
    reused = {event_id: count for event_id, count in per_event.items() if count > 1}

    monotonic_acks = sorted(
        float(record["monotonic_elapsed_seconds"])
        for record in acknowledged
        if isinstance(record.get("monotonic_elapsed_seconds"), (int, float))
    )
    if monotonic_acks:
        gap_basis = "probe_monotonic"
        gap_values = monotonic_acks
    else:
        gap_basis = "wall_clock"
        gap_values = sorted(
            value
            for value in (
                epoch(record.get("acknowledged_at")) for record in acknowledged
            )
            if value is not None
        )
    gaps = [
        round(later - earlier, 6)
        for earlier, later in zip(gap_values, gap_values[1:])
    ]

    first_success_after_action = None
    action_epoch = epoch(action_requested.get("ts")) if action_requested else None
    if action_epoch is not None:
        later = [
            value
            for value in (epoch(record.get("acknowledged_at")) for record in acknowledged)
            if value is not None and value >= action_epoch
        ]
        if later:
            first_success_after_action = round(min(later) - action_epoch, 6)

    action_completed_epoch = (
        epoch(action_completed.get("ts")) if action_completed else None
    )
    first_success_after_action_completed = None
    if action_completed_epoch is not None:
        later = [
            value
            for value in (epoch(record.get("acknowledged_at")) for record in acknowledged)
            if value is not None and value >= action_completed_epoch
        ]
        if later:
            first_success_after_action_completed = round(
                min(later) - action_completed_epoch, 6
            )

    error_attempts = [
        record for record in attempts if record.get("outcome") == "error"
    ]
    last_error = None
    last_error_monotonic = None
    first_success_after_last_error = None
    last_success_before_last_error = None
    success_gap_across_last_error = None
    if error_attempts:
        last_error = max(
            error_attempts,
            key=lambda record: (
                float(record.get("monotonic_elapsed_seconds") or 0.0),
                epoch(record.get("ts")) or 0.0,
            ),
        )
        last_error_monotonic = last_error.get("monotonic_elapsed_seconds")
        if last_error_monotonic is not None:
            later = sorted(
                float(record["monotonic_elapsed_seconds"])
                for record in acknowledged
                if isinstance(record.get("monotonic_elapsed_seconds"), (int, float))
                and float(record["monotonic_elapsed_seconds"])
                > float(last_error_monotonic)
            )
            earlier = [
                float(record["monotonic_elapsed_seconds"])
                for record in acknowledged
                if isinstance(record.get("monotonic_elapsed_seconds"), (int, float))
                and float(record["monotonic_elapsed_seconds"])
                <= float(last_error_monotonic)
            ]
            if later:
                first_success_after_last_error = round(
                    later[0] - float(last_error_monotonic), 6
                )
                if earlier:
                    last_success_before_last_error = max(earlier)
                    success_gap_across_last_error = round(
                        later[0] - last_success_before_last_error, 6
                    )

    visibility_delays = [
        float(record["visibility_delay_seconds"])
        for record in visibility
        if record.get("visibility_delay_seconds") is not None
    ]
    visibility_unavailable = [
        record for record in visibility if not record.get("found")
    ]

    error_categories: dict[str, int] = {}
    for record in attempts:
        category = record.get("error_category")
        if category:
            error_categories[str(category)] = error_categories.get(str(category), 0) + 1

    return {
        "records": len(records),
        "attempts": len(attempts),
        "acknowledged": len(acknowledged),
        "failed_attempts": sum(
            1 for record in attempts if record.get("outcome") == "error"
        ),
        "inserted": sum(1 for r in acknowledged if r.get("outcome") == "inserted"),
        "duplicates": sum(1 for r in acknowledged if r.get("outcome") == "duplicate"),
        "error_categories": dict(sorted(error_categories.items())),
        "events_with_retries": len(reused),
        "max_attempts_for_one_event": max(per_event.values()) if per_event else 0,
        "retried_event_ids": reused,
        "first_success_after_action_seconds": first_success_after_action,
        "first_success_after_action_requested_seconds": first_success_after_action,
        "first_success_after_action_completed_seconds": (
            first_success_after_action_completed
        ),
        "last_error_at": last_error.get("ts") if last_error else None,
        "last_error_monotonic_seconds": last_error_monotonic,
        "first_success_after_last_error_seconds": first_success_after_last_error,
        "last_success_before_last_error_monotonic_seconds": (
            last_success_before_last_error
        ),
        "success_gap_across_last_error_seconds": success_gap_across_last_error,
        "last_success_to_next_success_gaps_seconds": gaps,
        "last_success_to_next_success_gap_basis": gap_basis,
        "max_last_success_to_next_success_gap_seconds": max(gaps) if gaps else None,
        "action_requested_at": action_requested.get("ts") if action_requested else None,
        "action_completed_at": action_completed.get("ts") if action_completed else None,
        "action_exit_code": action_completed.get("exit_code") if action_completed else None,
        "visibility_configured": any(r.get("configured") for r in visibility),
        "visibility_observed": len(visibility_delays),
        "visibility_delays_seconds": visibility_delays,
        "visibility_unavailable": len(visibility_unavailable),
        "visibility_unavailable_reasons": sorted(
            {
                str(record.get("error"))
                for record in visibility_unavailable
                if record.get("error")
            }
        ),
        "pending_event_id": stopped.get("pending_event_id") if stopped else None,
        "probe_wall_duration_seconds": (
            stopped.get("wall_duration_seconds") if stopped else None
        ),
        "probe_summary": dict(stopped) if stopped else None,
    }


def load_jsonl(path: str | Path) -> tuple[list[dict[str, Any]], list[str]]:
    records: list[dict[str, Any]] = []
    warnings: list[str] = []
    try:
        handle = open(path, encoding="utf-8")
    except OSError as exc:
        return [], [f"{path}: cannot read: {exc}"]
    with handle:
        for line_number, line in enumerate(handle, start=1):
            text = line.strip()
            if not text:
                continue
            try:
                record = json.loads(text)
            except json.JSONDecodeError as exc:
                warnings.append(f"{path}:{line_number}: invalid JSON: {exc}")
                continue
            if not isinstance(record, Mapping):
                warnings.append(f"{path}:{line_number}: not a JSON object")
                continue
            records.append(dict(record))
    return records, warnings


class ActionScheduler:
    """Run one local operator action while the probe continues."""

    def __init__(
        self,
        runner: ProbeRunner,
        *,
        after_seconds: float,
        command: str,
        label: str = "local_action",
        cwd: str | None = None,
        redact_dsns: Sequence[str] = (),
    ) -> None:
        if after_seconds < 0:
            raise ValueError("after_seconds must be >= 0")
        if not command.strip():
            raise ValueError("action command must not be empty")
        self.runner = runner
        self.after_seconds = after_seconds
        self.command = command
        self.label = label
        self.cwd = cwd
        self.redact_dsns = tuple(dsn for dsn in redact_dsns if dsn)
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def join(self, timeout: float | None = None) -> None:
        if self._thread is not None:
            self._thread.join(timeout)

    def _run(self) -> None:
        time.sleep(self.after_seconds)
        self.runner.record(
            "action_requested",
            action=self.label,
            command=redact_text(self.command, *self.redact_dsns),
        )
        started = time.monotonic()
        try:
            completed = subprocess.run(
                self.command,
                shell=True,
                cwd=self.cwd,
                capture_output=True,
                text=True,
                timeout=120,
            )
            exit_code = completed.returncode
            stdout_tail = redact_text(
                (completed.stdout or "")[-2000:], *self.redact_dsns
            )
            stderr_tail = redact_text(
                (completed.stderr or "")[-2000:], *self.redact_dsns
            )
            error = None
        except Exception as exc:
            exit_code = None
            stdout_tail = ""
            stderr_tail = ""
            error = safe_error(exc, *self.redact_dsns)
        self.runner.record(
            "action_completed",
            action=self.label,
            exit_code=exit_code,
            elapsed_seconds=round(time.monotonic() - started, 6),
            stdout_tail=stdout_tail,
            stderr_tail=stderr_tail,
            error=error,
        )


def _jsonl_writer(path: str):
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    handle = destination.open("w", encoding="utf-8")
    lock = threading.Lock()

    def write(record: dict[str, Any]) -> None:
        with lock:
            handle.write(json.dumps(record, sort_keys=False) + "\n")
            handle.flush()

    def close() -> None:
        with lock:
            handle.close()

    return write, close


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--database-url",
        default=os.getenv("DATABASE_URL", ""),
        help="writer DSN (default: DATABASE_URL)",
    )
    parser.add_argument(
        "--reader-database-url",
        default=os.getenv("READ_DATABASE_URL", ""),
        help="optional readable endpoint (default: READ_DATABASE_URL)",
    )
    parser.add_argument("--run-id", default="")
    parser.add_argument("--camera-prefix", default="")
    parser.add_argument("--interval-seconds", type=float, default=1.0)
    parser.add_argument("--duration-seconds", type=float, default=30.0)
    parser.add_argument("--visibility-timeout-seconds", type=float, default=5.0)
    parser.add_argument("--output", default="")
    parser.add_argument(
        "--action-after-seconds",
        type=float,
        default=None,
        help="run --action-command this many seconds after the probe starts",
    )
    parser.add_argument(
        "--action-command",
        default="",
        help="local operator command for the failure rehearsal; never an "
        "unapproved AWS command",
    )
    parser.add_argument("--action-label", default="local_action")
    args = parser.parse_args(list(argv) if argv is not None else None)

    run_id = args.run_id.strip() or (
        "probe-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    )
    output = args.output or str(Path("runs") / run_id / "probe.jsonl")
    writer_dsn = args.database_url.strip()
    if not writer_dsn:
        print("probe_storage: DATABASE_URL or --database-url is required", file=sys.stderr)
        return 2

    write, close = _jsonl_writer(output)
    reader: ReaderObserver | None = None
    runner: ProbeRunner | None = None

    def emit(record: dict[str, Any]) -> None:
        write(record)

    try:
        TrafficEvent, PostgresSink = _load_app_modules()
        if args.reader_database_url.strip():
            reader = ReaderObserver(
                args.reader_database_url.strip(),
                visibility_timeout_seconds=args.visibility_timeout_seconds,
            )
        try:
            sink = PostgresSink(writer_dsn)
        except Exception as exc:
            category = categorize_error(exc)
            emit(
                {
                    "ts": utc_now(),
                    "run_id": run_id,
                    "kind": "probe_failed",
                    "error_category": category,
                    "error": safe_error(exc, writer_dsn),
                    "writer_endpoint": dsn_label(writer_dsn),
                }
            )
            print(
                f"probe_storage: cannot construct sink ({category}): "
                f"{safe_error(exc, writer_dsn)}",
                file=sys.stderr,
            )
            return 2

        redact_dsns = [
            writer_dsn,
            args.reader_database_url.strip(),
        ]
        runner = ProbeRunner(
            sink,
            run_id=run_id,
            interval_seconds=args.interval_seconds,
            duration_seconds=args.duration_seconds,
            reader=reader,
            emit=emit,
            camera_prefix=args.camera_prefix.strip() or None,
            TrafficEvent=TrafficEvent,
            redact_dsns=redact_dsns,
        )
        runner.record(
            "storage_observation",
            **observe_endpoint(writer_dsn, "writer"),
        )
        if reader is not None:
            runner.record(
                "storage_observation",
                **observe_endpoint(
                    args.reader_database_url.strip(), "reader"
                ),
            )

        running = {"value": True}

        def _stop(signum, frame):
            running["value"] = False

        signal.signal(signal.SIGINT, _stop)
        signal.signal(signal.SIGTERM, _stop)
        runner.should_continue = lambda: running["value"]

        scheduler: ActionScheduler | None = None
        if args.action_after_seconds is not None:
            if not args.action_command.strip():
                raise ProbeError(
                    "--action-after-seconds requires --action-command"
                )
            if args.action_after_seconds >= args.duration_seconds:
                raise ProbeError(
                    "--action-after-seconds must be less than --duration-seconds"
                )
            scheduler = ActionScheduler(
                runner,
                after_seconds=args.action_after_seconds,
                command=args.action_command,
                label=args.action_label,
                cwd=os.getcwd(),
                redact_dsns=redact_dsns,
            )
            scheduler.start()

        summary = runner.run()
        if scheduler is not None:
            scheduler.join(timeout=120)
        try:
            runner.record(
                "storage_observation",
                **observe_endpoint(writer_dsn, "writer"),
            )
            if reader is not None:
                runner.record(
                    "storage_observation",
                    **observe_endpoint(
                        args.reader_database_url.strip(), "reader"
                    ),
                )
        except Exception as exc:
            runner.record(
                "storage_observation_error",
                error=safe_error(exc, writer_dsn),
            )
        try:
            sink.close()
        except Exception:
            pass
        print(json.dumps(summary, indent=2))
        return 0
    except (ProbeError, ValueError) as exc:
        print(f"probe_storage: {safe_error(exc, writer_dsn)}", file=sys.stderr)
        return 2
    finally:
        close()


if __name__ == "__main__":
    sys.exit(main())
