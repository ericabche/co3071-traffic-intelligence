"""Defensive JSONL metrics aggregation for storage experiments.

``MetricsEmitter`` writes two record shapes:

    kind="<lifecycle>"   one immediate record
    kind="sample"        per-interval counters, with ``*_total`` values that
                         reset on every sample

Rates therefore come from ``sum(totals) / sum(window_seconds)`` over a shared
window.  A process killed with ``kill -9`` never writes its final partial
window or its ``worker_stopped`` lifetime counters, so these sums are observed
lower bounds, not a perfect audit.  Reconciliation against the expected event
IDs is the completeness check; these numbers describe attempts and shutdown
counters.
"""

from __future__ import annotations

import glob
import json
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence


@dataclass
class _MutableSource:
    source: str
    sample_count: int = 0
    window_seconds: float = 0.0
    totals: dict[str, float] = field(default_factory=dict)
    lifecycle: list[str] = field(default_factory=list)
    strategy: str | None = None
    worker_stopped: dict[str, Any] | None = None
    partitions: set[int] = field(default_factory=set)
    first_ts: str | None = None
    last_ts: str | None = None


@dataclass(frozen=True)
class FileSummary:
    path: str
    records: int
    warnings: int
    size_bytes: int
    first_ts: str | None
    last_ts: str | None


@dataclass(frozen=True)
class MetricsSummary:
    generated_at: str
    patterns: tuple[str, ...]
    files: tuple[FileSummary, ...]
    sources: tuple[dict[str, Any], ...]
    warnings: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "generated_at": self.generated_at,
            "patterns": list(self.patterns),
            "files": [file.__dict__ for file in self.files],
            "sources": list(self.sources),
            "warnings": list(self.warnings),
            "notes": [
                "*_total fields are per-sample window counts, not lifetime "
                "totals; rates use sum(totals)/sum(window_seconds).",
                "A kill -9 loses the final partial window and the "
                "worker_stopped lifetime counters.",
                "Reconciliation against expected Kafka event IDs, not these "
                "metrics alone, establishes completeness.",
            ],
        }


def expand_metrics_paths(patterns: Iterable[str]) -> list[str]:
    """Expand only the supplied paths/globs; never scan the filesystem."""

    paths: list[str] = []
    for pattern in patterns:
        if not pattern:
            continue
        matches = sorted(glob.glob(pattern))
        if matches:
            paths.extend(matches)
        elif Path(pattern).is_file():
            paths.append(pattern)
    # Preserve first-seen order while removing duplicates.
    return list(dict.fromkeys(os.path.abspath(path) for path in paths))


def _parse_ts(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed


def _source_summary(source: _MutableSource) -> dict[str, Any]:
    totals = {key: float(value) for key, value in sorted(source.totals.items())}
    rates = {
        key.removesuffix("_total") + "_per_second": round(value / source.window_seconds, 3)
        for key, value in totals.items()
        if source.window_seconds > 0
    }
    processed = totals.get("processed_total")
    duplicates = totals.get("duplicates_suppressed_total")
    ratio = (
        duplicates / processed
        if processed and duplicates is not None and processed > 0
        else None
    )
    return {
        "source": source.source,
        "sample_count": source.sample_count,
        "window_seconds": round(source.window_seconds, 3),
        "totals": totals,
        "rates": rates,
        "strategy": source.strategy,
        "lifecycle": source.lifecycle,
        "clean_shutdown": "worker_stopped" in source.lifecycle,
        "worker_stopped": source.worker_stopped,
        "current_partitions": sorted(source.partitions),
        "first_ts": source.first_ts,
        "last_ts": source.last_ts,
        "duplicate_attempt_ratio": ratio,
        "is_worker": bool(
            "worker_started" in source.lifecycle
            or "worker_stopped" in source.lifecycle
            or "processed_total" in totals
            or "duplicates_suppressed_total" in totals
        ),
        "is_producer": bool(
            "producer_started" in source.lifecycle
            or "producer_stopped" in source.lifecycle
            or "produced_total" in totals
            or "delivered_total" in totals
        ),
    }


def summarize_metrics(
    patterns: Sequence[str],
    *,
    now: datetime | None = None,
) -> MetricsSummary:
    paths = expand_metrics_paths(patterns)
    warnings: list[str] = []
    if not paths:
        warnings.append("no metrics files matched the supplied paths/globs")

    mutable: dict[str, _MutableSource] = {}
    file_summaries: list[FileSummary] = []

    for path in paths:
        record_count = 0
        file_warnings = 0
        first_ts: str | None = None
        last_ts: str | None = None
        try:
            size_bytes = os.path.getsize(path)
        except OSError as exc:
            warnings.append(f"{path}: cannot stat file: {exc}")
            file_summaries.append(
                FileSummary(path, 0, 1, 0, None, None)
            )
            continue

        try:
            handle = open(path, encoding="utf-8")
        except OSError as exc:
            warnings.append(f"{path}: cannot read file: {exc}")
            file_summaries.append(
                FileSummary(path, 0, 1, size_bytes, None, None)
            )
            continue

        with handle:
            for line_number, line in enumerate(handle, start=1):
                text = line.strip()
                if not text:
                    continue
                try:
                    record = json.loads(text)
                except json.JSONDecodeError as exc:
                    file_warnings += 1
                    warnings.append(f"{path}:{line_number}: invalid JSON: {exc}")
                    continue
                if not isinstance(record, Mapping):
                    file_warnings += 1
                    warnings.append(
                        f"{path}:{line_number}: record is not a JSON object"
                    )
                    continue

                record_count += 1
                ts = record.get("ts")
                if isinstance(ts, str):
                    if first_ts is None or ts < first_ts:
                        first_ts = ts
                    if last_ts is None or ts > last_ts:
                        last_ts = ts

                source_name = str(
                    record.get("source") or record.get("worker_id") or "(unknown)"
                )
                source = mutable.setdefault(
                    source_name, _MutableSource(source=source_name)
                )
                if isinstance(ts, str):
                    if source.first_ts is None or ts < source.first_ts:
                        source.first_ts = ts
                    if source.last_ts is None or ts > source.last_ts:
                        source.last_ts = ts

                kind = record.get("kind")
                if isinstance(kind, str):
                    if kind not in source.lifecycle:
                        source.lifecycle.append(kind)
                    if kind == "sample":
                        source.sample_count += 1
                        window = record.get("window_seconds")
                        if isinstance(window, (int, float)) and window >= 0:
                            source.window_seconds += float(window)
                        for key, value in record.items():
                            if key.endswith("_total") and isinstance(
                                value, (int, float)
                            ):
                                source.totals[key] = (
                                    source.totals.get(key, 0.0) + float(value)
                                )
                    elif kind == "worker_started":
                        strategy = record.get("commit_strategy")
                        if isinstance(strategy, str):
                            source.strategy = strategy
                    elif kind == "worker_stopped":
                        source.worker_stopped = {
                            key: record.get(key)
                            for key in ("written", "duplicates")
                            if key in record
                        }
                    elif kind == "partitions_assigned":
                        for partition in record.get("partitions") or ():
                            try:
                                source.partitions.add(int(partition))
                            except (TypeError, ValueError):
                                continue
                    elif kind == "partitions_revoked":
                        for partition in record.get("partitions") or ():
                            try:
                                source.partitions.discard(int(partition))
                            except (TypeError, ValueError):
                                continue

        file_summaries.append(
            FileSummary(
                path=path,
                records=record_count,
                warnings=file_warnings,
                size_bytes=size_bytes,
                first_ts=first_ts,
                last_ts=last_ts,
            )
        )

    sources = tuple(
        _source_summary(source)
        for source in sorted(mutable.values(), key=lambda item: item.source)
    )
    return MetricsSummary(
        generated_at=(now or datetime.now(timezone.utc)).isoformat(),
        patterns=tuple(patterns),
        files=tuple(file_summaries),
        sources=sources,
        warnings=tuple(warnings),
    )


def worker_duplicate_attempts(summary: MetricsSummary) -> dict[str, Any]:
    """Convenience view used by reconciliation and collection."""

    processed = 0.0
    duplicates = 0.0
    for source in summary.sources:
        if not source["is_worker"]:
            continue
        processed += float(source["totals"].get("processed_total", 0.0))
        duplicates += float(
            source["totals"].get("duplicates_suppressed_total", 0.0)
        )
    return {
        "processed_attempts_from_samples": processed,
        "duplicate_attempts_from_samples": duplicates,
        "duplicate_attempt_ratio": (
            duplicates / processed if processed > 0 else None
        ),
        "note": (
            "processed counts handled attempts, including suppressed duplicate "
            "writes; duplicates counts conflicting insert attempts, not duplicate "
            "rows. A kill -9 loses the final partial sample window."
        ),
    }
