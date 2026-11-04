"""Defensive reader for the workers' append-only JSONL metrics.

The emitter writes two record shapes (``app/metrics/emit.py``):

* ``kind="worker_started"`` / ``worker_stopped`` / ``partitions_assigned`` /
  ``partitions_revoked`` — discrete lifecycle records.
* ``kind="sample"`` — interval records.  Their ``*_total`` fields are counts
  for that interval only and reset on every sample.

This module is stateless: every call re-reads the explicitly supplied glob and
builds a fresh snapshot.  That is what prevents a repeated dashboard refresh
from adding yesterday's samples to today's counters.  It never scans the
filesystem beyond the supplied path/glob.
"""

from __future__ import annotations

import glob
import json
import math
import os
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping

STATE_ACTIVE = "active"
STATE_STOPPED = "stopped"
STATE_STALE = "stale"
STATE_UNKNOWN = "unknown"


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _parse_timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        return _utc(datetime.fromisoformat(text))
    except ValueError:
        return None


def _finite_float(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _non_empty_text(value: Any) -> str | None:
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def _partition_number(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    return None


@dataclass(frozen=True)
class MetricsWarning:
    """One parse or file problem, retained for an honest warning count."""

    path: str
    line_number: int | None
    message: str

    def display(self) -> str:
        location = Path(self.path).name if self.path else "metrics"
        if self.line_number is not None:
            location = f"{location}:{self.line_number}"
        return f"{location}: {self.message}"


@dataclass(frozen=True)
class MetricsFileInfo:
    path: str
    size_bytes: int | None
    modified_at: datetime | None
    records: int
    warnings: int
    error: str | None = None


@dataclass(frozen=True)
class WorkerMetrics:
    """Health and recent throughput for one metrics ``source``.

    ``processed_per_second`` is a combined rate over a shared wall-clock
    window: sum of interval totals divided by sum of interval durations.  It
    is deliberately not an average of per-sample rates.
    """

    source: str
    state: str
    state_detail: str
    first_seen: datetime | None
    last_seen: datetime | None
    last_sample_at: datetime | None
    last_sample_age_seconds: float | None
    strategy: str | None
    partitions: tuple[int, ...]
    processed_per_second: float | None
    duplicates_per_second: float | None
    suppressed_duplicate_ratio: float | None
    processed_window_total: float
    duplicates_window_total: float
    rate_window_observed_seconds: float
    last_sample_processed_per_second: float | None
    sample_count: int
    record_count: int


@dataclass(frozen=True)
class MetricsSnapshot:
    glob_pattern: str
    files: tuple[MetricsFileInfo, ...]
    workers: tuple[WorkerMetrics, ...]
    warnings: tuple[MetricsWarning, ...]
    fetched_at: datetime
    interval_seconds: float
    stale_after_seconds: float
    rate_window_seconds: float
    total_records: int

    @property
    def warning_count(self) -> int:
        return len(self.warnings)

    @property
    def latest_file_modified_at(self) -> datetime | None:
        times = [f.modified_at for f in self.files if f.modified_at is not None]
        return max(times) if times else None

    @property
    def overall_state(self) -> str:
        if not self.workers:
            return STATE_UNKNOWN
        states = {worker.state for worker in self.workers}
        if STATE_ACTIVE in states:
            return STATE_ACTIVE
        if STATE_STALE in states:
            return STATE_STALE
        if STATE_STOPPED in states:
            return STATE_STOPPED
        return STATE_UNKNOWN


@dataclass(frozen=True)
class _ParsedRecord:
    path: str
    line_number: int
    source: str
    ts: datetime
    kind: str
    data: Mapping[str, Any]
    window_seconds: float | None
    totals: Mapping[str, float]
    partition_keys: tuple[int, ...]


def _expand_paths(pattern: str, warnings: list[MetricsWarning]) -> list[str]:
    """Expand only the operator-supplied path/glob, never the whole disk."""

    if not pattern or not pattern.strip():
        warnings.append(
            MetricsWarning(
                "",
                None,
                "METRICS_GLOB is not configured; worker health is unknown",
            )
        )
        return []

    expanded = os.path.expanduser(pattern.strip())
    try:
        matches = glob.glob(expanded, recursive=True)
    except (OSError, re.error) as exc:  # type: ignore[name-defined]
        warnings.append(
            MetricsWarning("", None, f"invalid METRICS_GLOB: {type(exc).__name__}")
        )
        return []

    paths: list[str] = []
    seen: set[str] = set()
    for match in sorted(matches):
        try:
            path = Path(match)
            if not path.is_file():
                continue
            canonical = str(path.resolve())
        except OSError as exc:
            warnings.append(
                MetricsWarning(
                    match,
                    None,
                    f"could not resolve path: {type(exc).__name__}",
                )
            )
            continue
        if canonical not in seen:
            seen.add(canonical)
            paths.append(canonical)

    if not paths:
        warnings.append(
            MetricsWarning(
                expanded,
                None,
                "no metrics files matched METRICS_GLOB",
            )
        )
    return paths


def _parse_line(
    path: str,
    line_number: int,
    line: str,
    warnings: list[MetricsWarning],
) -> _ParsedRecord | None:
    try:
        raw = json.loads(line)
    except (json.JSONDecodeError, UnicodeDecodeError):
        warnings.append(
            MetricsWarning(path, line_number, "malformed or partial JSON line")
        )
        return None

    if not isinstance(raw, dict):
        warnings.append(
            MetricsWarning(path, line_number, "JSON value is not an object")
        )
        return None

    kind = _non_empty_text(raw.get("kind"))
    if kind is None:
        warnings.append(MetricsWarning(path, line_number, "missing kind"))
        return None

    source = _non_empty_text(raw.get("source")) or _non_empty_text(
        raw.get("worker_id")
    )
    if source is None:
        warnings.append(
            MetricsWarning(path, line_number, "missing source/worker_id")
        )
        return None

    ts = _parse_timestamp(raw.get("ts"))
    if ts is None:
        warnings.append(
            MetricsWarning(path, line_number, "missing or invalid timestamp")
        )
        return None

    window_seconds: float | None = None
    totals: dict[str, float] = {}
    partition_keys: tuple[int, ...] = ()
    if kind == "sample":
        window_seconds = _finite_float(raw.get("window_seconds"))
        if window_seconds is None or window_seconds <= 0:
            warnings.append(
                MetricsWarning(
                    path,
                    line_number,
                    "sample has no positive window_seconds; excluded from rates",
                )
            )
            window_seconds = None
        for key, value in raw.items():
            if not key.endswith("_total"):
                continue
            number = _finite_float(value)
            if number is not None:
                totals[key] = number
        progress = raw.get("partition_progress")
        if isinstance(progress, dict):
            parsed = [
                number
                for key in progress
                if (number := _partition_number(key)) is not None
            ]
            partition_keys = tuple(sorted(set(parsed)))

    return _ParsedRecord(
        path=path,
        line_number=line_number,
        source=source,
        ts=ts,
        kind=kind,
        data=raw,
        window_seconds=window_seconds,
        totals=totals,
        partition_keys=partition_keys,
    )


def _read_file(
    path: str,
    warnings: list[MetricsWarning],
) -> tuple[list[_ParsedRecord], MetricsFileInfo]:
    records: list[_ParsedRecord] = []
    file_warnings = 0
    size: int | None = None
    modified: datetime | None = None

    try:
        stat = os.stat(path)
        size = stat.st_size
        modified = datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc)
    except OSError as exc:
        warnings.append(
            MetricsWarning(path, None, f"could not stat file: {type(exc).__name__}")
        )
        file_warnings += 1

    try:
        with open(path, "r", encoding="utf-8", errors="replace") as handle:
            for line_number, line in enumerate(handle, start=1):
                if not line.strip():
                    continue
                before = len(warnings)
                record = _parse_line(path, line_number, line, warnings)
                if record is not None:
                    records.append(record)
                if len(warnings) > before:
                    file_warnings += len(warnings) - before
    except OSError as exc:
        warnings.append(
            MetricsWarning(path, None, f"could not read file: {type(exc).__name__}")
        )
        file_warnings += 1

    if size == 0:
        warnings.append(MetricsWarning(path, None, "metrics file is empty"))
        file_warnings += 1

    return records, MetricsFileInfo(
        path=path,
        size_bytes=size,
        modified_at=modified,
        records=len(records),
        warnings=file_warnings,
    )


def _combined_rate(
    samples: Iterable[_ParsedRecord],
    now: datetime,
    window_seconds: float,
) -> tuple[float | None, float, float, float]:
    """Return (rate, processed_total, duplicates_total, observed_seconds).

    Missing ``*_total`` keys are treated as zero for that interval: the
    emitter only creates a counter when it was incremented, so absence means
    "no occurrences in this window", not "unknown".
    """

    cutoff = now - timedelta(seconds=window_seconds)
    processed = 0.0
    duplicates = 0.0
    observed = 0.0
    for sample in samples:
        if sample.window_seconds is None:
            continue
        if sample.ts < cutoff or sample.ts > now:
            continue
        observed += sample.window_seconds
        processed += sample.totals.get("processed_total", 0.0)
        duplicates += sample.totals.get("duplicates_suppressed_total", 0.0)

    if observed <= 0:
        return None, processed, duplicates, 0.0
    return processed / observed, processed, duplicates, observed


def _summarize_worker(
    source: str,
    records: list[_ParsedRecord],
    *,
    now: datetime,
    stale_after_seconds: float,
    rate_window_seconds: float,
) -> WorkerMetrics:
    records.sort(key=lambda record: (record.ts, record.path, record.line_number))

    first_seen = records[0].ts if records else None
    last_seen = records[-1].ts if records else None
    strategy: str | None = None
    lifecycle: str | None = None
    partitions: set[int] = set()
    explicit_partition_records = False
    samples: list[_ParsedRecord] = []

    for record in records:
        if record.kind == "worker_started":
            lifecycle = "started"
            partitions.clear()
            value = _non_empty_text(record.data.get("commit_strategy"))
            if value is not None:
                strategy = value
        elif record.kind == "worker_stopped":
            lifecycle = "stopped"
            partitions.clear()
        elif record.kind == "partitions_assigned":
            explicit_partition_records = True
            value = record.data.get("partitions")
            if isinstance(value, list):
                partitions = {
                    number
                    for item in value
                    if (number := _partition_number(item)) is not None
                }
        elif record.kind == "partitions_revoked":
            explicit_partition_records = True
            value = record.data.get("partitions")
            if isinstance(value, list):
                revoked = {
                    number
                    for item in value
                    if (number := _partition_number(item)) is not None
                }
                partitions.difference_update(revoked)
        elif record.kind == "sample":
            samples.append(record)
            value = _non_empty_text(record.data.get("commit_strategy"))
            if value is not None:
                strategy = value
            if not explicit_partition_records:
                # The worker prunes partition_progress in on_assign, so the
                # latest sample is a reasonable fallback only when the file has
                # no explicit assign/revoke records at all.
                partitions = set(record.partition_keys)

    last_sample = samples[-1] if samples else None
    last_sample_age: float | None = None
    last_sample_rate: float | None = None
    if last_sample is not None:
        last_sample_age = max(0.0, (now - last_sample.ts).total_seconds())
        if last_sample.window_seconds:
            last_sample_rate = (
                last_sample.totals.get("processed_total", 0.0)
                / last_sample.window_seconds
            )

    processed_rate, processed_total, duplicate_total, observed = _combined_rate(
        samples, now, rate_window_seconds
    )
    duplicate_rate = (
        duplicate_total / observed if observed > 0 else None
    )
    duplicate_ratio = (
        duplicate_total / processed_total if processed_total > 0 else None
    )

    if lifecycle == "stopped":
        state = STATE_STOPPED
        detail = "stopped (worker_stopped record; not a crash inference)"
    elif last_seen is None:
        state = STATE_UNKNOWN
        detail = "unknown (no parseable records)"
    else:
        age = max(0.0, (now - last_seen).total_seconds())
        if age <= stale_after_seconds:
            state = STATE_ACTIVE
            detail = (
                f"active (last record {age:.1f}s ago; stale threshold "
                f"{stale_after_seconds:.1f}s)"
            )
        else:
            state = STATE_STALE
            detail = (
                f"stale/no heartbeat (last record {age:.1f}s ago; threshold "
                f"{stale_after_seconds:.1f}s). A stale metrics file does not "
                "prove the worker crashed."
            )

    return WorkerMetrics(
        source=source,
        state=state,
        state_detail=detail,
        first_seen=first_seen,
        last_seen=last_seen,
        last_sample_at=last_sample.ts if last_sample else None,
        last_sample_age_seconds=last_sample_age,
        strategy=strategy,
        partitions=tuple(sorted(partitions)),
        processed_per_second=processed_rate,
        duplicates_per_second=duplicate_rate,
        suppressed_duplicate_ratio=duplicate_ratio,
        processed_window_total=processed_total,
        duplicates_window_total=duplicate_total,
        rate_window_observed_seconds=observed,
        last_sample_processed_per_second=last_sample_rate,
        sample_count=len(samples),
        record_count=len(records),
    )


def read_metrics(
    glob_pattern: str,
    *,
    now: datetime | None = None,
    interval_seconds: float = 2.0,
    stale_after_seconds: float | None = None,
    rate_window_seconds: float = 60.0,
) -> MetricsSnapshot:
    """Read the explicit metrics glob into a fresh, immutable snapshot.

    ``now`` is injectable so tests can make active/stale decisions
    deterministic.  The caller supplies the rate window; rates combine only
    samples whose interval-end timestamps fall inside that shared window.
    """

    if interval_seconds <= 0:
        raise ValueError("interval_seconds must be > 0")
    if rate_window_seconds <= 0:
        raise ValueError("rate_window_seconds must be > 0")
    reference = _utc(now) if now is not None else datetime.now(timezone.utc)
    stale = (
        max(3.0 * interval_seconds, 5.0)
        if stale_after_seconds is None
        else float(stale_after_seconds)
    )

    warnings: list[MetricsWarning] = []
    paths = _expand_paths(glob_pattern, warnings)

    records: list[_ParsedRecord] = []
    files: list[MetricsFileInfo] = []
    for path in paths:
        parsed, info = _read_file(path, warnings)
        records.extend(parsed)
        files.append(info)

    by_source: dict[str, list[_ParsedRecord]] = {}
    for record in records:
        by_source.setdefault(record.source, []).append(record)

    workers = [
        _summarize_worker(
            source,
            source_records,
            now=reference,
            stale_after_seconds=stale,
            rate_window_seconds=rate_window_seconds,
        )
        for source, source_records in sorted(by_source.items())
    ]

    return MetricsSnapshot(
        glob_pattern=glob_pattern,
        files=tuple(files),
        workers=tuple(workers),
        warnings=tuple(warnings),
        fetched_at=reference,
        interval_seconds=float(interval_seconds),
        stale_after_seconds=stale,
        rate_window_seconds=float(rate_window_seconds),
        total_records=len(records),
    )
