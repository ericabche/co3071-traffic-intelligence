#!/usr/bin/env python3
"""Build a 300k-row fixture and benchmark the dashboard's real query set.

The benchmark imports ``dashboard.data.build_event_queries`` and
``fetch_event_summary``, so it measures the exact SQL and connection behavior
used by the UI rather than a hand-copied approximation.  Scenarios cover the
dashboard's filters (all time, recent windows, type, severity, camera and
worker), both uncached and with a TTL cache matching the dashboard's
``min(refresh_seconds, 2s)`` cache boundary.

Use a disposable performance database.  This tool refuses a non-empty table
unless ``--reuse-fixture`` is supplied; raw run logs belong under ignored
``runs/`` and sanitized results under ``results/storage/``.

Typical run (from the repository root):
    PYTHONPATH=app:. python -m storage.scripts.benchmark_dashboard \
        --database-url postgresql://postgres:traffic@localhost:5432/traffic_perf \
        --rows 300000 --repetitions 20 \
        --output results/storage/dashboard_benchmark.json \
        --csv results/storage/dashboard_benchmark.csv

The ``--active-ingestion`` phase starts a local probe process writing probe-
prefixed rows, so event reads are measured while the table is changing.  It
does not use AWS.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import platform
import random
import signal
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence

from storage.scripts.probe_storage import load_jsonl, summarize_probe_records
from storage.scripts.util import dsn_label, percentile, safe_error

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_ROWS = 300_000
DEFAULT_REPETITIONS = 20
DEFAULT_THRESHOLD_SECONDS = 1.0
CACHE_TTL_SECONDS = 2.0
MAX_CACHE_ENTRIES = 64

EVENT_TYPE_WEIGHTS = {
    "accident": 2,
    "overspeeding": 45,
    "no_helmet": 35,
    "wrong_way": 8,
    "illegal_stop": 10,
}
SEVERITY_BY_TYPE = {
    "accident": ("high", "critical"),
    "overspeeding": ("low", "medium", "high"),
    "no_helmet": ("low", "medium"),
    "wrong_way": ("medium", "high"),
    "illegal_stop": ("low", "medium"),
}


class BenchmarkError(RuntimeError):
    pass


def _load_dashboard_modules():
    try:
        from dashboard.data import (
            EventFilters,
            build_event_queries,
            fetch_event_summary,
            read_only_connection,
        )
    except ImportError as exc:  # pragma: no cover - environment dependent
        raise BenchmarkError(
            "benchmark_dashboard requires the dashboard and application "
            "modules; run with PYTHONPATH=app:. from the repository root"
        ) from exc
    return EventFilters, build_event_queries, fetch_event_summary, read_only_connection


def _load_psycopg():
    try:
        import psycopg
    except ImportError as exc:  # pragma: no cover - environment dependent
        raise BenchmarkError(
            "benchmark_dashboard requires psycopg; install app/requirements.txt"
        ) from exc
    return psycopg


def generate_rows(
    count: int,
    *,
    anchor: datetime | None = None,
    seed: int = 3071,
    camera_count: int = 500,
) -> Iterator[tuple[Any, ...]]:
    """Yield valid, uniquely keyed rows without holding the fixture in memory."""

    if count <= 0:
        raise ValueError("count must be > 0")
    rng = random.Random(seed)
    anchor = anchor or datetime.now(timezone.utc)
    cameras = [f"PERF-{index:04d}" for index in range(camera_count)]
    sequences = {camera: 0 for camera in cameras}
    workers = ("worker-1", "worker-2", "worker-3")

    for index in range(count):
        camera = rng.choice(cameras)
        sequences[camera] += 1
        event_type = rng.choices(
            list(EVENT_TYPE_WEIGHTS), weights=list(EVENT_TYPE_WEIGHTS.values()), k=1
        )[0]
        severity = rng.choice(SEVERITY_BY_TYPE[event_type])
        # Spread across seven days so 1h/24h/all-time filters differ.
        detected = anchor - timedelta(seconds=rng.uniform(0, 7 * 24 * 3600))
        processed = detected + timedelta(seconds=rng.uniform(0.5, 30.0))
        processed_by = rng.choice(workers) if index % 20 else None
        processed_at = processed.isoformat() if processed_by else None
        location = json.dumps(
            {
                "lat": round(10.77 + rng.uniform(-0.05, 0.05), 6),
                "lon": round(106.69 + rng.uniform(-0.05, 0.05), 6),
            }
        )
        event_id = uuid.UUID(int=(0x9E3779B9 << 96) + index)
        yield (
            str(event_id),
            camera,
            sequences[camera],
            event_type,
            severity,
            detected.isoformat(),
            round(rng.uniform(0.62, 0.99), 3),
            location,
            processed_at,
            processed_by,
        )


def _copy_row(writer: csv.writer, copy: Any, buffer: io.StringIO, row: Sequence[Any]) -> None:
    writer.writerow(row)
    copy.write(buffer.getvalue())
    buffer.seek(0)
    buffer.truncate(0)


def load_fixture_copy(
    dsn: str,
    *,
    rows: int = DEFAULT_ROWS,
    seed: int = 3071,
    anchor: datetime | None = None,
) -> dict[str, Any]:
    """Load rows with COPY and run ANALYZE; the database must be empty."""

    psycopg = _load_psycopg()
    conn = psycopg.connect(dsn, autocommit=False)
    started = time.perf_counter()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM events")
            existing = int(cur.fetchone()[0])
            if existing:
                raise BenchmarkError(
                    f"performance database already has {existing} row(s); "
                    "use a disposable empty database or --reuse-fixture"
                )

            with cur.copy(
                "COPY events (event_id, camera_id, sequence, event_type, "
                "severity, detected_at, confidence, location, processed_at, "
                "processed_by) FROM STDIN WITH (FORMAT csv)"
            ) as copy:
                buffer = io.StringIO()
                writer = csv.writer(buffer, lineterminator="\n")
                for row in generate_rows(rows, anchor=anchor, seed=seed):
                    _copy_row(writer, copy, buffer, row)
            conn.commit()
            analyze_started = time.perf_counter()
            cur.execute("ANALYZE events")
            conn.commit()
            analyze_seconds = time.perf_counter() - analyze_started
            cur.execute("SELECT count(*) FROM events")
            stored = int(cur.fetchone()[0])
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    return {
        "rows_requested": rows,
        "rows_stored": stored,
        "load_seconds": round(time.perf_counter() - started, 3),
        "analyze_seconds": round(analyze_seconds, 3),
        "seed": seed,
        "anchor": (anchor or datetime.now(timezone.utc)).isoformat(),
    }


def _hashable(value: Any) -> Any:
    """Convert query parameters (which may contain lists) to a cache key."""

    if isinstance(value, Mapping):
        return tuple(
            sorted((str(key), _hashable(item)) for key, item in value.items())
        )
    if isinstance(value, (list, tuple)):
        return tuple(_hashable(item) for item in value)
    if isinstance(value, datetime):
        return value.isoformat()
    return value


@dataclass
class CacheEntry:
    expires_at: float
    value: Any


class TtlCache:
    """Small stand-in for the dashboard's Streamlit cache boundary.

    The app caches the whole summary for ``min(refresh_seconds, 2s)``; the
    benchmark measures that same TTL behavior without starting a Streamlit
    runtime.
    """

    def __init__(
        self,
        ttl_seconds: float,
        *,
        max_entries: int = MAX_CACHE_ENTRIES,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if ttl_seconds < 0:
            raise ValueError("ttl_seconds must be >= 0")
        self.ttl_seconds = ttl_seconds
        self.max_entries = max_entries
        self.clock = clock
        self._entries: dict[Any, CacheEntry] = {}
        self.hits = 0
        self.misses = 0

    def get_or_call(self, key: Any, loader: Callable[[], Any]) -> Any:
        now = self.clock()
        entry = self._entries.get(key)
        if entry is not None and entry.expires_at > now:
            self.hits += 1
            return entry.value
        self.misses += 1
        value = loader()
        if len(self._entries) >= self.max_entries:
            # Evict the earliest-expiring entry; for equal TTLs this is the
            # oldest insertion and therefore a simple bounded LRU approximation.
            oldest = min(self._entries, key=lambda item: self._entries[item].expires_at)
            self._entries.pop(oldest, None)
        self._entries[key] = CacheEntry(now + self.ttl_seconds, value)
        return value


def timing_stats(values: Sequence[float]) -> dict[str, Any]:
    if not values:
        return {"count": 0, "min_ms": None, "p50_ms": None, "p95_ms": None,
                "max_ms": None, "mean_ms": None}
    seconds = [float(value) for value in values]
    return {
        "count": len(seconds),
        "min_ms": round(min(seconds) * 1000, 3),
        "p50_ms": round((percentile(seconds, 0.50) or 0.0) * 1000, 3),
        "p95_ms": round((percentile(seconds, 0.95) or 0.0) * 1000, 3),
        "max_ms": round(max(seconds) * 1000, 3),
        "mean_ms": round(sum(seconds) / len(seconds) * 1000, 3),
    }


def _scenario_filters(EventFilters: Any, now: datetime) -> dict[str, Any]:
    return {
        "all_time": EventFilters(),
        "last_24h": EventFilters(since=now - timedelta(hours=24)),
        "last_hour_overspeeding": EventFilters(
            since=now - timedelta(hours=1), event_types=("overspeeding",)
        ),
        "critical_24h": EventFilters(
            since=now - timedelta(hours=24), severities=("critical",)
        ),
        "camera_24h": EventFilters(
            since=now - timedelta(hours=24), camera_id="PERF-0001"
        ),
        "worker_24h": EventFilters(
            since=now - timedelta(hours=24), processed_by="worker-1"
        ),
    }


def _execute_query(cur: Any, query: Any) -> None:
    cur.execute(query.sql, query.params)
    cur.fetchall()


def benchmark_queries(
    dsn: str,
    queries: Sequence[Any],
    *,
    repetitions: int,
) -> dict[str, Any]:
    _, _, _, read_only_connection = _load_dashboard_modules()
    timings: dict[str, list[float]] = {query.name: [] for query in queries}
    with read_only_connection(
        dsn,
        statement_timeout_ms=2000,
        application_name="traffic-benchmark-queries",
    ) as conn:
        for _ in range(repetitions):
            with conn.transaction():
                with conn.cursor() as cur:
                    for query in queries:
                        started = time.perf_counter()
                        _execute_query(cur, query)
                        timings[query.name].append(time.perf_counter() - started)
    return {name: timing_stats(values) for name, values in timings.items()}


def benchmark_bundle(
    dsn: str,
    filters: Any,
    *,
    repetitions: int,
    fetch_event_summary: Callable[..., Any],
) -> dict[str, Any]:
    timings: list[float] = []
    for _ in range(repetitions):
        started = time.perf_counter()
        fetch_event_summary(dsn, filters)
        timings.append(time.perf_counter() - started)
    return timing_stats(timings)


def benchmark_cached_bundle(
    dsn: str,
    filters: Any,
    *,
    repetitions: int,
    fetch_event_summary: Callable[..., Any],
    cache_ttl_seconds: float = CACHE_TTL_SECONDS,
) -> dict[str, Any]:
    cache = TtlCache(cache_ttl_seconds)
    key = (dsn, repr(filters))
    cold_started = time.perf_counter()
    cache.get_or_call(key, lambda: fetch_event_summary(dsn, filters))
    cold_seconds = time.perf_counter() - cold_started
    timings: list[float] = []
    for _ in range(repetitions):
        started = time.perf_counter()
        cache.get_or_call(key, lambda: fetch_event_summary(dsn, filters))
        timings.append(time.perf_counter() - started)
    return {
        "cold_ms": round(cold_seconds * 1000, 3),
        "hits": cache.hits,
        "misses": cache.misses,
        **timing_stats(timings),
    }


def benchmark_cached_queries(
    dsn: str,
    queries: Sequence[Any],
    *,
    repetitions: int,
    cache_ttl_seconds: float = CACHE_TTL_SECONDS,
) -> dict[str, Any]:
    _, _, _, read_only_connection = _load_dashboard_modules()
    cache = TtlCache(cache_ttl_seconds)
    timings: dict[str, list[float]] = {query.name: [] for query in queries}
    cold: dict[str, float] = {}
    with read_only_connection(
        dsn,
        statement_timeout_ms=2000,
        application_name="traffic-benchmark-cache",
    ) as conn:
        for query in queries:
            def loader(query=query):
                with conn.transaction():
                    with conn.cursor() as cur:
                        _execute_query(cur, query)

            key = (dsn, query.name, _hashable(query.params))
            started = time.perf_counter()
            cache.get_or_call(key, loader)
            cold[query.name] = time.perf_counter() - started
            for _ in range(repetitions):
                started = time.perf_counter()
                cache.get_or_call(key, loader)
                timings[query.name].append(time.perf_counter() - started)
    return {
        name: {
            "cold_ms": round(cold[name] * 1000, 3),
            "hits": cache.hits,
            "misses": cache.misses,
            **timing_stats(values),
        }
        for name, values in timings.items()
    }


def _git_value(*args: str) -> str | None:
    try:
        return subprocess.check_output(
            ["git", "-C", str(REPO_ROOT), *args],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.SubprocessError):
        return None


def _metadata(dsn: str, rows: int) -> dict[str, Any]:
    psycopg = _load_psycopg()
    conn = psycopg.connect(dsn, autocommit=True)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT current_database(), current_setting('server_version'), "
                "version(), pg_is_in_recovery(), "
                "pg_size_pretty(pg_total_relation_size('events')), "
                "pg_size_pretty(pg_relation_size('events'))"
            )
            row = cur.fetchone()
            cur.execute("SELECT indexname FROM pg_indexes WHERE tablename='events' ORDER BY indexname")
            indexes = [item[0] for item in cur.fetchall()]
    finally:
        conn.close()

    cpu = ""
    try:
        with open("/proc/cpuinfo", encoding="utf-8") as handle:
            for line in handle:
                if line.lower().startswith("model name"):
                    cpu = line.split(":", 1)[1].strip()
                    break
    except OSError:
        pass

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "database_endpoint": dsn_label(dsn),
        "database": row[0],
        "postgres_server_version": row[1],
        "postgres_version": row[2],
        "in_recovery": row[3],
        "table_total_size": row[4],
        "table_size": row[5],
        "indexes": indexes,
        "rows": rows,
        "database_topology": (
            "local single primary (pg_is_in_recovery=false)"
            if not row[3]
            else "single standby endpoint (pg_is_in_recovery=true)"
        ),
        "git_commit": _git_value("rev-parse", "HEAD"),
        "git_dirty": bool(_git_value("status", "--porcelain")),
        "host": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "processor": platform.processor() or cpu,
            "cpu_count": os.cpu_count(),
            "python": sys.version.split()[0],
        },
        "cache_ttl_seconds": CACHE_TTL_SECONDS,
    }


def _row_count(dsn: str) -> int:
    psycopg = _load_psycopg()
    conn = psycopg.connect(dsn, autocommit=True)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM events")
            return int(cur.fetchone()[0])
    finally:
        conn.close()


def _start_ingestion(
    dsn: str,
    run_id: str,
    *,
    duration_seconds: float,
    interval_seconds: float,
) -> tuple[subprocess.Popen, Path]:
    output = REPO_ROOT / "runs" / run_id / "benchmark-ingestion.jsonl"
    output.parent.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [str(REPO_ROOT / "app"), str(REPO_ROOT)]
    )
    command = [
        sys.executable,
        "-m",
        "storage.scripts.probe_storage",
        "--database-url",
        dsn,
        "--run-id",
        f"{run_id}-ingest",
        "--camera-prefix",
        f"probe-{run_id}",
        "--interval-seconds",
        str(interval_seconds),
        "--duration-seconds",
        str(duration_seconds),
        "--output",
        str(output),
    ]
    process = subprocess.Popen(
        command,
        cwd=REPO_ROOT,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        text=True,
    )
    # Give the probe time to construct its sink and begin writing before the
    # first ingestion-phase query starts.
    time.sleep(1.5)
    return process, output


def _stop_ingestion(process: subprocess.Popen) -> int | None:
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
    try:
        return process.wait(timeout=20)
    except subprocess.TimeoutExpired:
        process.kill()
        return process.wait(timeout=10)


def _ingestion_summary(output: Path) -> dict[str, Any]:
    records, warnings = load_jsonl(output)
    summary = summarize_probe_records(records)
    summary["warnings"] = warnings
    try:
        summary["probe_output"] = output.resolve().relative_to(REPO_ROOT).as_posix()
    except (OSError, ValueError):
        summary["probe_output"] = output.name
    return summary


def _slow_query_plans(
    dsn: str,
    queries: Sequence[Any],
    results: Mapping[str, Any],
    *,
    threshold_seconds: float,
) -> dict[str, Any]:
    _, _, _, read_only_connection = _load_dashboard_modules()
    plans: dict[str, Any] = {}
    slow = [
        query
        for query in queries
        if (results.get(query.name, {}).get("p95_ms") or 0.0)
        > threshold_seconds * 1000
    ]
    if not slow:
        return plans

    with read_only_connection(
        dsn,
        statement_timeout_ms=30000,
        application_name="traffic-benchmark-explain",
    ) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                for query in slow:
                    cur.execute(
                        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query.sql,
                        query.params,
                    )
                    plans[query.name] = cur.fetchone()[0]
    return plans


def run_benchmark(
    dsn: str,
    *,
    rows: int,
    repetitions: int,
    seed: int,
    load_fixture_flag: bool,
    reuse_fixture: bool,
    active_ingestion_seconds: float,
    ingest_interval_seconds: float,
    threshold_seconds: float,
    run_id: str,
) -> dict[str, Any]:
    EventFilters, build_event_queries, fetch_event_summary, _ = (
        _load_dashboard_modules()
    )

    if load_fixture_flag:
        if not reuse_fixture:
            load_result = load_fixture_copy(dsn, rows=rows, seed=seed)
        else:
            load_result = {"reused": True}
    else:
        load_result = {"reused": True}

    actual_rows = _row_count(dsn)
    now = datetime.now(timezone.utc)
    scenarios = _scenario_filters(EventFilters, now)
    metadata = _metadata(dsn, actual_rows)
    metadata.update(
        {
            "repetitions": repetitions,
            "threshold_seconds": threshold_seconds,
            "load": load_result,
            "fixture_anchor": now.isoformat(),
        }
    )

    output: dict[str, Any] = {
        "metadata": metadata,
        "scenarios": [],
        "verdict": None,
    }

    for scenario_name, filters in scenarios.items():
        queries = build_event_queries(filters)
        uncached_queries = benchmark_queries(
            dsn, queries, repetitions=repetitions
        )
        bundle = benchmark_bundle(
            dsn,
            filters,
            repetitions=repetitions,
            fetch_event_summary=fetch_event_summary,
        )
        cached_bundle = benchmark_cached_bundle(
            dsn,
            filters,
            repetitions=repetitions,
            fetch_event_summary=fetch_event_summary,
        )
        cached_queries = benchmark_cached_queries(
            dsn, queries, repetitions=repetitions
        )
        slow_plans = _slow_query_plans(
            dsn,
            queries,
            uncached_queries,
            threshold_seconds=threshold_seconds,
        )
        output["scenarios"].append(
            {
                "name": scenario_name,
                "filters": {
                    "since": filters.since.isoformat() if filters.since else None,
                    "until": filters.until.isoformat() if filters.until else None,
                    "event_types": list(filters.event_types),
                    "severities": list(filters.severities),
                    "camera_id": filters.camera_id,
                    "processed_by": filters.processed_by,
                },
                "query_count": len(queries),
                "queries": uncached_queries,
                "bundle": bundle,
                "cached_bundle": cached_bundle,
                "cached_queries": cached_queries,
                "slow_query_plans": slow_plans,
            }
        )

    if active_ingestion_seconds > 0:
        before = _row_count(dsn)
        process, output_path = _start_ingestion(
            dsn,
            run_id,
            duration_seconds=max(active_ingestion_seconds, 300.0),
            interval_seconds=ingest_interval_seconds,
        )
        ingestion_results: dict[str, Any] = {}
        try:
            for scenario_name, filters in scenarios.items():
                queries = build_event_queries(filters)
                ingestion_results[scenario_name] = {
                    "queries": benchmark_queries(
                        dsn, queries, repetitions=repetitions
                    ),
                    "bundle": benchmark_bundle(
                        dsn,
                        filters,
                        repetitions=repetitions,
                        fetch_event_summary=fetch_event_summary,
                    ),
                }
        finally:
            exit_code = _stop_ingestion(process)
        after = _row_count(dsn)
        ingestion_summary = _ingestion_summary(output_path)
        duration = ingestion_summary.get("probe_wall_duration_seconds")
        acknowledged = ingestion_summary.get("acknowledged")
        if duration and acknowledged:
            ingestion_summary["acknowledged_per_second"] = round(
                acknowledged / duration, 3
            )
        output["active_ingestion"] = {
            "before_rows": before,
            "after_rows": after,
            "rows_added": after - before,
            "probe_exit_code": exit_code,
            "summary": ingestion_summary,
            "scenarios": ingestion_results,
        }

    all_p95 = [
        query["p95_ms"]
        for scenario in output["scenarios"]
        for query in scenario["queries"].values()
        if query["p95_ms"] is not None
    ]
    bundle_p95 = [
        scenario["bundle"]["p95_ms"]
        for scenario in output["scenarios"]
        if scenario["bundle"]["p95_ms"] is not None
    ]
    output["verdict"] = {
        "max_query_p95_ms": max(all_p95) if all_p95 else None,
        "max_bundle_p95_ms": max(bundle_p95) if bundle_p95 else None,
        "threshold_ms": threshold_seconds * 1000,
        "meets_threshold": (
            bool(all_p95)
            and bool(bundle_p95)
            and all(value <= threshold_seconds * 1000 for value in all_p95)
            and all(value <= threshold_seconds * 1000 for value in bundle_p95)
        ),
    }
    return output


def _write_csv(output: Mapping[str, Any], path: str) -> Path:
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "scenario",
        "query",
        "count",
        "min_ms",
        "p50_ms",
        "p95_ms",
        "max_ms",
        "mean_ms",
        "bundle_p50_ms",
        "bundle_p95_ms",
        "cached_bundle_p50_ms",
        "cached_bundle_p95_ms",
        "ingestion_p50_ms",
        "ingestion_p95_ms",
    ]
    with destination.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for scenario in output["scenarios"]:
            ingestion = output.get("active_ingestion", {}).get("scenarios", {}).get(
                scenario["name"], {}
            )
            for name, stats in scenario["queries"].items():
                writer.writerow(
                    {
                        "scenario": scenario["name"],
                        "query": name,
                        **{key: stats.get(key) for key in fields[2:8]},
                        "bundle_p50_ms": scenario["bundle"].get("p50_ms"),
                        "bundle_p95_ms": scenario["bundle"].get("p95_ms"),
                        "cached_bundle_p50_ms": scenario["cached_bundle"].get(
                            "p50_ms"
                        ),
                        "cached_bundle_p95_ms": scenario["cached_bundle"].get(
                            "p95_ms"
                        ),
                        "ingestion_p50_ms": (
                            ingestion.get("queries", {})
                            .get(name, {})
                            .get("p50_ms")
                        ),
                        "ingestion_p95_ms": (
                            ingestion.get("queries", {})
                            .get(name, {})
                            .get("p95_ms")
                        ),
                    }
                )
    return destination


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--database-url",
        default=os.getenv("DATABASE_URL", ""),
        help="disposable performance database DSN (default: DATABASE_URL)",
    )
    parser.add_argument("--rows", type=int, default=DEFAULT_ROWS)
    parser.add_argument("--repetitions", type=int, default=DEFAULT_REPETITIONS)
    parser.add_argument("--seed", type=int, default=3071)
    parser.add_argument("--run-id", default="")
    parser.add_argument(
        "--load-fixture",
        action="store_true",
        help="load the fixture; the database must be empty",
    )
    parser.add_argument(
        "--reuse-fixture",
        action="store_true",
        help="reuse an existing fixture and skip the load-count failure",
    )
    parser.add_argument(
        "--active-ingestion-seconds",
        type=float,
        default=15.0,
        help="duration of the local ingestion phase; 0 disables it",
    )
    parser.add_argument(
        "--ingest-interval-seconds",
        type=float,
        default=0.05,
        help="probe write interval during active ingestion",
    )
    parser.add_argument(
        "--threshold-seconds", type=float, default=DEFAULT_THRESHOLD_SECONDS
    )
    parser.add_argument("--output", required=True)
    parser.add_argument("--csv", default="")
    args = parser.parse_args(list(argv) if argv is not None else None)

    dsn = args.database_url.strip()
    if not dsn:
        print("benchmark_dashboard: DATABASE_URL or --database-url is required", file=sys.stderr)
        return 2
    if args.rows < 1 or args.repetitions < 1:
        print("benchmark_dashboard: --rows and --repetitions must be >= 1", file=sys.stderr)
        return 2

    run_id = args.run_id.strip() or (
        "perf-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    )
    try:
        result = run_benchmark(
            dsn,
            rows=args.rows,
            repetitions=args.repetitions,
            seed=args.seed,
            load_fixture_flag=args.load_fixture,
            reuse_fixture=args.reuse_fixture,
            active_ingestion_seconds=args.active_ingestion_seconds,
            ingest_interval_seconds=args.ingest_interval_seconds,
            threshold_seconds=args.threshold_seconds,
            run_id=run_id,
        )
    except Exception as exc:
        print(
            f"benchmark_dashboard: {safe_error(exc, dsn)}",
            file=sys.stderr,
        )
        return 2

    destination = Path(args.output)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(
        json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8"
    )
    print(f"benchmark report: {destination}")
    print(json.dumps(result["verdict"], indent=2))
    if args.csv:
        csv_path = _write_csv(result, args.csv)
        print(f"benchmark csv: {csv_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
