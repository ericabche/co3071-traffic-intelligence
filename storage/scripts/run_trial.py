#!/usr/bin/env python3
"""Run one isolated local delivery/crash/restart trial.

A trial gets its own Kafka topic, consumer group, disposable database and
metrics directory.  One producer runs against two workers; the runner records a
baseline, optionally kills one worker with SIGKILL or restarts PostgreSQL,
lets the survivor drain, captures the expected Kafka IDs independently, and
reconciles them with stored rows.

The runner never moves a Kafka commit point and never changes the sink's
one-reconnect/one-retry policy.  If a PostgreSQL restart kills the original
workers, that is recorded as a G3 blocker, not as sustained recovery.  An
optional ``--restart-workers-after-db`` starts replacement workers and labels
them as an external restart; it does not turn the result into "the original
worker survived".

Usage:
    PYTHONPATH=app:. python -m storage.scripts.run_trial \
        --strategy effectively_once --duration-seconds 12 \
        --crash-after-seconds 7 --run-id effectively_once-1

Raw JSONL/logs stay under ignored ``runs/<run-id>/``.  A compact result JSON is
written there too; ``collect_results.py`` turns several trials into sanitized
summaries under ``results/storage/``.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import signal
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from storage.scripts.analyze_storage import analyze
from storage.scripts.capture_expected import capture_topic_manifest
from storage.scripts.manifest import save_manifest
from storage.scripts.metrics_summary import summarize_metrics
from storage.scripts.util import dsn_label, json_safe, safe_error

REPO_ROOT = Path(__file__).resolve().parents[2]
APP_DIR = REPO_ROOT / "app"
SCHEMA_PATH = REPO_ROOT / "storage" / "schema.sql"
DEFAULT_ADMIN_DSN = "postgresql://postgres:traffic@localhost:5432/postgres"
VALID_STRATEGIES = ("at_most_once", "at_least_once", "effectively_once")


class TrialError(RuntimeError):
    pass


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sanitize_name(value: str, *, prefix: str = "", max_length: int = 63) -> str:
    """Make a Kafka/database-safe suffix while keeping it identifiable."""

    cleaned = re.sub(r"[^a-z0-9_]+", "_", value.lower()).strip("_")
    cleaned = cleaned or "run"
    if cleaned[0].isdigit():
        cleaned = "r_" + cleaned
    combined = f"{prefix}{cleaned}" if prefix else cleaned
    return combined[:max_length].rstrip("_")


def _load_kafka():
    try:
        from confluent_kafka import Consumer, TopicPartition
        from confluent_kafka.admin import AdminClient, NewTopic
    except ImportError as exc:  # pragma: no cover - environment dependent
        raise TrialError(
            "run_trial requires confluent-kafka; install app/requirements.txt"
        ) from exc
    return Consumer, TopicPartition, AdminClient, NewTopic


def _load_psycopg():
    try:
        import psycopg
        from psycopg.conninfo import conninfo_to_dict, make_conninfo
    except ImportError as exc:  # pragma: no cover - environment dependent
        raise TrialError(
            "run_trial requires psycopg; install app/requirements.txt"
        ) from exc
    return psycopg, conninfo_to_dict, make_conninfo


def create_topic(bootstrap_servers: str, topic: str, partitions: int) -> None:
    Consumer, TopicPartition, AdminClient, NewTopic = _load_kafka()
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    metadata = admin.list_topics(timeout=10)
    if topic in metadata.topics:
        raise TrialError(f"topic {topic!r} already exists; use a unique run id")

    futures = admin.create_topics(
        [NewTopic(topic, num_partitions=partitions, replication_factor=1)],
        request_timeout=20,
    )
    for topic_name, future in futures.items():
        try:
            future.result(timeout=20)
        except Exception as exc:
            raise TrialError(
                f"could not create topic {topic_name!r}: {safe_error(exc)}"
            ) from None


def delete_topic(bootstrap_servers: str, topic: str) -> None:
    _, _, AdminClient, _ = _load_kafka()
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    futures = admin.delete_topics([topic], request_timeout=20)
    for _, future in futures.items():
        try:
            future.result(timeout=20)
        except Exception:
            pass


def _admin_dsn() -> str:
    return os.getenv("ADMIN_DATABASE_URL", DEFAULT_ADMIN_DSN)


def _database_conninfo(admin_dsn: str, database: str) -> str:
    _, conninfo_to_dict, make_conninfo = _load_psycopg()
    try:
        params = conninfo_to_dict(admin_dsn)
    except Exception as exc:
        raise TrialError(
            f"invalid ADMIN_DATABASE_URL ({type(exc).__name__})"
        ) from None
    params["dbname"] = database
    return make_conninfo(**params)


def create_database(admin_dsn: str, database: str) -> None:
    psycopg, _, _ = _load_psycopg()
    admin = psycopg.connect(
        _database_conninfo(admin_dsn, "postgres"), autocommit=True
    )
    try:
        with admin.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM pg_database WHERE datname = %s", (database,)
            )
            if cur.fetchone():
                raise TrialError(
                    f"database {database!r} already exists; use a unique run id"
                )
            cur.execute(f'CREATE DATABASE "{database}"')
    finally:
        admin.close()


def drop_database(admin_dsn: str, database: str) -> None:
    psycopg, _, _ = _load_psycopg()
    admin = psycopg.connect(
        _database_conninfo(admin_dsn, "postgres"), autocommit=True
    )
    try:
        with admin.cursor() as cur:
            cur.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = %s AND pid <> pg_backend_pid()",
                (database,),
            )
            cur.execute(f'DROP DATABASE IF EXISTS "{database}"')
    finally:
        admin.close()


def apply_schema(database_dsn: str) -> None:
    psycopg, _, _ = _load_psycopg()
    conn = psycopg.connect(database_dsn, autocommit=True)
    try:
        schema = SCHEMA_PATH.read_text(encoding="utf-8")
        with conn.cursor() as cur:
            cur.execute(schema)
    finally:
        conn.close()


def _topic_watermarks(
    bootstrap_servers: str, topic: str
) -> tuple[dict[int, int], dict[int, int]]:
    Consumer, TopicPartition, _, _ = _load_kafka()
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"trial-watermark-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
        }
    )
    try:
        metadata = consumer.list_topics(topic, timeout=10)
        if topic not in metadata.topics:
            raise TrialError(f"topic {topic!r} does not exist")
        partitions = sorted(metadata.topics[topic].partitions)
        lows: dict[int, int] = {}
        highs: dict[int, int] = {}
        for partition in partitions:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition), timeout=10, cached=False
            )
            lows[partition] = int(low)
            highs[partition] = int(high)
        return lows, highs
    finally:
        consumer.close()


def _committed_offsets(
    bootstrap_servers: str, group_id: str, topic: str, partitions: Sequence[int]
) -> dict[int, int | None]:
    Consumer, TopicPartition, _, _ = _load_kafka()
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
        }
    )
    try:
        tps = [TopicPartition(topic, partition) for partition in partitions]
        committed = consumer.committed(tps, timeout=10)
        return {
            item.partition: (
                int(item.offset) if item.offset is not None and item.offset >= 0 else None
            )
            for item in committed
        }
    finally:
        consumer.close()


def _lag(
    committed: Mapping[int, int | None], ends: Mapping[int, int]
) -> dict[str, Any]:
    per_partition: dict[str, int | None] = {}
    complete = True
    for partition in sorted(ends):
        end = int(ends[partition])
        offset = committed.get(partition)
        if offset is None:
            complete = complete and end == 0
            per_partition[str(partition)] = None
        else:
            per_partition[str(partition)] = max(0, end - offset)
            complete = complete and offset >= end
    return {"complete": complete, "per_partition": per_partition}


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    if not path.is_file():
        return records
    try:
        with path.open(encoding="utf-8") as handle:
            for line in handle:
                text = line.strip()
                if not text:
                    continue
                try:
                    record = json.loads(text)
                except json.JSONDecodeError:
                    continue
                if isinstance(record, dict):
                    records.append(record)
    except OSError:
        pass
    return records


def wait_for_assignments(
    metrics_paths: Sequence[Path],
    *,
    expected_partitions: int,
    timeout_seconds: float = 30.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        assigned_union: set[int] = set()
        per_worker: dict[str, list[int]] = {}
        for path in metrics_paths:
            latest: list[int] = []
            for record in _read_jsonl(path):
                if record.get("kind") == "partitions_assigned":
                    latest = [int(part) for part in record.get("partitions") or []]
            if latest:
                per_worker[path.stem] = sorted(latest)
                assigned_union.update(latest)
        if len(assigned_union) >= expected_partitions:
            return {
                "ready": True,
                "waited_seconds": round(timeout_seconds - max(0, deadline - time.monotonic()), 3),
                "per_worker": per_worker,
            }
        time.sleep(0.25)
    return {
        "ready": False,
        "waited_seconds": timeout_seconds,
        "per_worker": {},
    }


def _start_process(
    command: Sequence[str],
    *,
    cwd: Path,
    env: Mapping[str, str],
    log_path: Path,
) -> subprocess.Popen:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    handle = log_path.open("w", encoding="utf-8")
    process = subprocess.Popen(
        list(command),
        cwd=str(cwd),
        env=dict(env),
        stdout=handle,
        stderr=subprocess.STDOUT,
        text=True,
    )
    process._trial_log_handle = handle  # type: ignore[attr-defined]
    return process


def _stop_process(
    process: subprocess.Popen | None, *, timeout: float = 15.0
) -> int | None:
    if process is None:
        return None
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
    try:
        return process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        process.kill()
        try:
            return process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            return None
    finally:
        handle = getattr(process, "_trial_log_handle", None)
        if handle is not None:
            handle.close()


def _worker_env(
    base: Mapping[str, str],
    *,
    worker_id: str,
    metrics_path: Path,
    strategy: str,
    database_url: str,
    topic: str,
    group_id: str,
    settings: Mapping[str, Any],
    bootstrap_servers: str,
) -> dict[str, str]:
    env = dict(base)
    env.update(
        {
            "BOOTSTRAP_SERVERS": bootstrap_servers,
            "TOPIC": topic,
            "CONSUMER_GROUP": group_id,
            "DATABASE_URL": database_url,
            "COMMIT_STRATEGY": strategy,
            "WORKER_ID": worker_id,
            "METRICS_PATH": str(metrics_path),
            "METRICS_INTERVAL_SECONDS": str(settings["metrics_interval_seconds"]),
            "PROCESSING_COST_SECONDS": str(settings["processing_cost_seconds"]),
            "EVENTS_PER_SECOND": str(settings["events_per_second"]),
            "CAMERA_COUNT": str(settings["camera_count"]),
            "PYTHONPATH": str(APP_DIR),
        }
    )
    return env


def _producer_env(
    base: Mapping[str, str],
    *,
    metrics_path: Path,
    topic: str,
    settings: Mapping[str, Any],
    bootstrap_servers: str,
) -> dict[str, str]:
    env = dict(base)
    env.update(
        {
            "BOOTSTRAP_SERVERS": bootstrap_servers,
            "TOPIC": topic,
            "METRICS_PATH": str(metrics_path),
            "METRICS_INTERVAL_SECONDS": str(settings["metrics_interval_seconds"]),
            "EVENTS_PER_SECOND": str(settings["events_per_second"]),
            "CAMERA_COUNT": str(settings["camera_count"]),
            "PYTHONPATH": str(APP_DIR),
        }
    )
    return env


def _database_counts(database_url: str) -> dict[str, int]:
    psycopg, _, _ = _load_psycopg()
    conn = psycopg.connect(database_url, autocommit=True)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*), count(DISTINCT event_id) FROM events")
            total, distinct = cur.fetchone()
            return {"rows": int(total), "distinct_event_ids": int(distinct)}
    finally:
        conn.close()


def _restart_postgres(timeout_seconds: float = 180.0) -> dict[str, Any]:
    started = time.monotonic()
    requested_at = utc_now()
    command = ["docker", "compose", "restart", "postgres"]
    try:
        completed = subprocess.run(
            command,
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=timeout_seconds,
        )
        exit_code = completed.returncode
        stdout = completed.stdout[-2000:]
        stderr = completed.stderr[-2000:]
    except Exception as exc:
        return {
            "command": " ".join(command),
            "exit_code": None,
            "error": safe_error(exc),
            "requested_at": requested_at,
            "completed_at": utc_now(),
            "elapsed_seconds": round(time.monotonic() - started, 3),
            "database_healthy": False,
        }

    healthy = False
    healthy_started = time.monotonic()
    while time.monotonic() - healthy_started < 60:
        check = subprocess.run(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                "postgres",
                "pg_isready",
                "-U",
                "postgres",
                "-d",
                "traffic",
            ],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
        )
        if check.returncode == 0:
            healthy = True
            break
        time.sleep(0.5)
    return {
        "command": " ".join(command),
        "exit_code": exit_code,
        "stdout_tail": stdout,
        "stderr_tail": stderr,
        "requested_at": requested_at,
        "completed_at": utc_now(),
        "elapsed_seconds": round(time.monotonic() - started, 3),
        "database_healthy": healthy,
        "health_wait_seconds": round(time.monotonic() - healthy_started, 3),
    }


@dataclass
class TrialPaths:
    run_dir: Path
    expected: Path
    analysis: Path
    result: Path
    producer_metrics: Path
    worker_metrics: list[Path]
    baseline: Path
    recovery: Path


def _paths(run_dir: Path, workers: int) -> TrialPaths:
    return TrialPaths(
        run_dir=run_dir,
        expected=run_dir / "expected.json",
        analysis=run_dir / "analysis.json",
        result=run_dir / "result.json",
        producer_metrics=run_dir / "producer.jsonl",
        worker_metrics=[run_dir / f"worker-{index}.jsonl" for index in range(1, workers + 1)],
        baseline=run_dir / "baseline.json",
        recovery=run_dir / "recovery.txt",
    )


def _write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(json_safe(value), indent=2) + "\n", encoding="utf-8"
    )


def run_trial(args: argparse.Namespace) -> dict[str, Any]:
    if args.strategy not in VALID_STRATEGIES:
        raise TrialError(f"strategy must be one of {VALID_STRATEGIES}")
    if args.crash_after_seconds and args.restart_postgres_after_seconds:
        raise TrialError(
            "--crash-after-seconds and --restart-postgres-after-seconds are "
            "mutually exclusive"
        )
    if args.duration_seconds <= 0:
        raise TrialError("--duration-seconds must be > 0")
    if args.crash_after_seconds and args.crash_after_seconds >= args.duration_seconds:
        raise TrialError("--crash-after-seconds must be less than --duration-seconds")
    if (
        args.restart_postgres_after_seconds
        and args.restart_postgres_after_seconds >= args.duration_seconds
    ):
        raise TrialError(
            "--restart-postgres-after-seconds must be less than "
            "--duration-seconds"
        )

    run_id = args.run_id.strip() or (
        f"{args.strategy}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    )
    safe_run_id = sanitize_name(run_id, max_length=40)
    topic = args.topic or sanitize_name(run_id, prefix="p3-run-", max_length=200)
    group_id = sanitize_name(run_id, prefix="p3-group-", max_length=200)
    database = sanitize_name(run_id, prefix="p3_run_", max_length=63)
    run_dir = Path(args.runs_dir) / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    paths = _paths(run_dir, args.workers)

    admin_dsn = args.admin_database_url or _admin_dsn()
    database_url = _database_conninfo(admin_dsn, database)
    settings = {
        "strategy": args.strategy,
        "duration_seconds": args.duration_seconds,
        "crash_after_seconds": args.crash_after_seconds or None,
        "restart_postgres_after_seconds": (
            args.restart_postgres_after_seconds or None
        ),
        "restart_workers_after_db": bool(args.restart_workers_after_db),
        "events_per_second": args.events_per_second,
        "camera_count": args.camera_count,
        "processing_cost_seconds": args.processing_cost_seconds,
        "metrics_interval_seconds": args.metrics_interval_seconds,
        "partitions": args.partitions,
        "workers": args.workers,
        "drain_timeout_seconds": args.drain_timeout_seconds,
        "bootstrap_servers": args.bootstrap_servers,
        "admin_database": dsn_label(admin_dsn),
        "database": dsn_label(database_url),
        "topic": topic,
        "consumer_group": group_id,
    }

    result: dict[str, Any] = {
        "run_id": run_id,
        "safe_run_id": safe_run_id,
        "strategy": args.strategy,
        "settings": settings,
        "timestamps": {"started_at": utc_now()},
        "evidence_paths": {
            "run_dir": str(run_dir),
            "expected_manifest": str(paths.expected),
            "analysis": str(paths.analysis),
            "baseline": str(paths.baseline),
            "recovery_analysis": str(paths.recovery),
            "producer_metrics": str(paths.producer_metrics),
            "worker_metrics": [str(path) for path in paths.worker_metrics],
        },
        "environment": {
            key: value
            for key, value in os.environ.items()
            if key
            in {
                "LD_LIBRARY_PATH",
                "PYTHONPATH",
                "VIRTUAL_ENV",
            }
        },
    }

    base_env = dict(os.environ)
    producer: subprocess.Popen | None = None
    workers: list[subprocess.Popen] = []

    try:
        create_database(admin_dsn, database)
        apply_schema(database_url)
    except Exception as exc:
        result["status"] = "setup_failed"
        result["error"] = safe_error(exc, admin_dsn, database_url)
        _write_json(paths.result, result)
        raise

    try:
        create_topic(args.bootstrap_servers, topic, args.partitions)
    except Exception:
        if args.cleanup:
            drop_database(admin_dsn, database)
        result["status"] = "setup_failed"
        result["error"] = safe_error(
            TrialError(f"topic {topic!r} could not be created"), admin_dsn
        )
        _write_json(paths.result, result)
        raise

    try:
        for index in range(1, args.workers + 1):
            worker_id = f"worker-{index}"
            worker_metrics = run_dir / f"{worker_id}.jsonl"
            env = _worker_env(
                base_env,
                worker_id=worker_id,
                metrics_path=worker_metrics,
                strategy=args.strategy,
                database_url=database_url,
                topic=topic,
                group_id=group_id,
                settings=settings,
                bootstrap_servers=args.bootstrap_servers,
            )
            workers.append(
                _start_process(
                    [sys.executable, "-m", "worker.main"],
                    cwd=APP_DIR,
                    env=env,
                    log_path=run_dir / f"{worker_id}.log",
                )
            )
        original_workers = list(workers)
        result["processes"] = {
            "workers": [
                {"worker_id": f"worker-{index + 1}", "pid": process.pid}
                for index, process in enumerate(workers)
            ]
        }
        assignment = wait_for_assignments(
            paths.worker_metrics,
            expected_partitions=args.partitions,
            timeout_seconds=30,
        )
        result["assignment"] = assignment

        producer_env = _producer_env(
            base_env,
            metrics_path=paths.producer_metrics,
            topic=topic,
            settings=settings,
            bootstrap_servers=args.bootstrap_servers,
        )
        producer_started = utc_now()
        producer = _start_process(
            [sys.executable, "-m", "producer.main"],
            cwd=APP_DIR,
            env=producer_env,
            log_path=run_dir / "producer.log",
        )
        producer_started_mono = time.monotonic()
        result["timestamps"]["producer_started_at"] = producer_started
        result["processes"]["producer"] = {"pid": producer.pid}

        action_at: str | None = None
        action_result: dict[str, Any] | None = None
        if args.crash_after_seconds:
            time.sleep(args.crash_after_seconds)
            action_at = utc_now()
            alive = [process for process in workers if process.poll() is None]
            if not alive:
                raise TrialError("no worker was alive at the scheduled crash time")
            victim = alive[0]
            victim_worker = f"worker-{workers.index(victim) + 1}"
            baseline_ends = _topic_watermarks(args.bootstrap_servers, topic)[1]
            baseline_committed = _committed_offsets(
                args.bootstrap_servers,
                group_id,
                topic,
                sorted(baseline_ends),
            )
            _write_json(
                paths.baseline,
                {
                    "at": action_at,
                    "database_counts": _database_counts(database_url),
                    "topic_end_offsets": baseline_ends,
                    "committed_offsets": baseline_committed,
                    "lag": _lag(baseline_committed, baseline_ends),
                    "worker_exit_codes": [
                        process.poll() for process in workers
                    ],
                },
            )
            os.kill(victim.pid, signal.SIGKILL)
            action_result = {
                "type": "kill_9",
                "at": action_at,
                "worker_id": victim_worker,
                "pid": victim.pid,
            }
            result["action"] = action_result
        elif args.restart_postgres_after_seconds:
            time.sleep(args.restart_postgres_after_seconds)
            action_at = utc_now()
            before = {
                "database_counts": _database_counts(database_url),
                "worker_exit_codes": [process.poll() for process in workers],
            }
            restart = _restart_postgres()
            after_exit_codes = [process.poll() for process in workers]
            action_result = {
                "type": "postgres_restart",
                "at": action_at,
                "before": before,
                "restart": restart,
                "worker_exit_codes_after_restart": after_exit_codes,
            }
            result["action"] = action_result

            if args.restart_workers_after_db and any(
                code is not None for code in after_exit_codes
            ):
                # This is an explicitly labelled external restart, not proof
                # that the original worker recovered. Stop any original worker
                # still alive so there is only one process per worker id while
                # the replacements drain the backlog.
                for process in original_workers:
                    _stop_process(process, timeout=5)
                replacements: list[subprocess.Popen] = []
                for index in range(1, args.workers + 1):
                    worker_id = f"worker-{index}"
                    worker_metrics = run_dir / f"{worker_id}.jsonl"
                    env = _worker_env(
                        base_env,
                        worker_id=worker_id,
                        metrics_path=worker_metrics,
                        strategy=args.strategy,
                        database_url=database_url,
                        topic=topic,
                        group_id=group_id,
                        settings=settings,
                        bootstrap_servers=args.bootstrap_servers,
                    )
                    replacements.append(
                        _start_process(
                            [sys.executable, "-m", "worker.main"],
                            cwd=APP_DIR,
                            env=env,
                            log_path=run_dir / f"{worker_id}-replacement.log",
                        )
                    )
                workers.extend(replacements)
                action_result["external_worker_restart"] = {
                    "at": utc_now(),
                    "original_workers_stopped_before_replacement": True,
                    "pids": [
                        {"worker_id": f"worker-{index + 1}", "pid": process.pid}
                        for index, process in enumerate(replacements)
                    ],
                }

        elapsed = time.monotonic() - producer_started_mono
        if elapsed < args.duration_seconds:
            time.sleep(args.duration_seconds - elapsed)

        producer_exit = _stop_process(producer, timeout=20)
        producer = None
        result["timestamps"]["producer_stopped_at"] = utc_now()
        result["processes"]["producer"]["exit_code"] = producer_exit

        ends = _topic_watermarks(args.bootstrap_servers, topic)[1]
        try:
            manifest = capture_topic_manifest(
                topic=topic,
                run_id=run_id,
                bootstrap_servers=args.bootstrap_servers,
                timeout_seconds=180,
            )
            save_manifest(manifest, paths.expected)
            result["expected"] = manifest.summary()
        except Exception as exc:
            result["expected"] = {"error": safe_error(exc)}
            result["status"] = "capture_failed"
            raise

        drain_started = time.monotonic()
        drain_complete = False
        drain_reason = "timeout"
        last_lag: dict[str, Any] = {}
        while time.monotonic() - drain_started < args.drain_timeout_seconds:
            alive = [process for process in workers if process.poll() is None]
            committed = _committed_offsets(
                args.bootstrap_servers, group_id, topic, sorted(ends)
            )
            last_lag = _lag(committed, ends)
            if last_lag["complete"]:
                drain_complete = True
                drain_reason = "committed_offsets_reached_end"
                break
            if not alive:
                drain_reason = "no_worker_alive"
                break
            time.sleep(0.5)
        result["drain"] = {
            "complete": drain_complete,
            "reason": drain_reason,
            "waited_seconds": round(time.monotonic() - drain_started, 3),
            "end_offsets": ends,
            "last_lag": last_lag,
            "worker_exit_codes": [process.poll() for process in workers],
        }
        result["original_worker_exit_codes_at_end"] = [
            process.poll() for process in original_workers
        ]

        for process in workers:
            _stop_process(process, timeout=15)
        result["timestamps"]["finished_at"] = utc_now()
        result["processes"]["workers"] = [
            {
                "worker_id": f"worker-{index + 1}",
                "pid": process.pid,
                "exit_code": process.poll(),
            }
            for index, process in enumerate(workers)
        ]

        try:
            analysis = analyze(
                str(paths.expected),
                database_url,
                exclude_camera_prefixes=("probe-",),
                metrics_patterns=[str(run_dir / "*.jsonl")],
                max_list=10000,
            )
            _write_json(paths.analysis, analysis)
            result["analysis_counts"] = analysis["counts"]
            result["verdict"] = analysis["verdict"]
            result["duplicate_attempts"] = analysis.get("duplicate_attempts")
        except Exception as exc:
            result["analysis_error"] = safe_error(exc, database_url)
            result["status"] = "analysis_failed"
            raise

        metrics = summarize_metrics([str(run_dir / "*.jsonl")])
        result["metrics"] = metrics.to_dict()

        recovery_paths = [str(path) for path in paths.worker_metrics if path.exists()]
        recovery = subprocess.run(
            [sys.executable, "scripts/analyze_recovery.py", *recovery_paths],
            cwd=APP_DIR,
            capture_output=True,
            text=True,
            timeout=60,
        )
        paths.recovery.write_text(
            (recovery.stdout or "") + (recovery.stderr or ""),
            encoding="utf-8",
        )
        result["recovery_analysis_exit_code"] = recovery.returncode
        result["recovery_analysis_path"] = str(paths.recovery)

        counts = result["analysis_counts"]
        if not drain_complete:
            status = "incomplete_drain"
        elif counts["missing_expected_event_ids"] == 0:
            if action_result and action_result["type"] == "postgres_restart":
                original_codes = result.get(
                    "original_worker_exit_codes_at_end",
                    action_result.get("worker_exit_codes_after_restart", []),
                )
                if all(code is None for code in original_codes):
                    status = "completed_original_workers_survived_restart"
                elif action_result.get("external_worker_restart"):
                    status = "completed_after_external_restart"
                else:
                    status = "completed_original_workers_exited"
            else:
                status = "completed"
        elif args.strategy == "at_most_once":
            status = "loss_observed_at_most_once"
        else:
            status = "unexpected_loss_post_write_strategy"
        result["status"] = status

        if args.cleanup:
            delete_topic(args.bootstrap_servers, topic)
            drop_database(admin_dsn, database)
            result["cleanup"] = {"topic_deleted": True, "database_dropped": True}
        else:
            result["cleanup"] = {"topic_deleted": False, "database_dropped": False}

        _write_json(paths.result, result)
        return result

    except Exception as exc:
        result.setdefault("status", "failed")
        result["error"] = safe_error(exc, admin_dsn, database_url)
        result["timestamps"]["failed_at"] = utc_now()
        _stop_process(producer, timeout=10)
        for process in workers:
            _stop_process(process, timeout=5)
        _write_json(paths.result, result)
        raise


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", default="")
    parser.add_argument("--strategy", required=True, choices=VALID_STRATEGIES)
    parser.add_argument("--duration-seconds", type=float, default=12.0)
    parser.add_argument("--crash-after-seconds", type=float, default=0.0)
    parser.add_argument("--restart-postgres-after-seconds", type=float, default=0.0)
    parser.add_argument("--restart-workers-after-db", action="store_true")
    parser.add_argument("--events-per-second", type=float, default=60.0)
    parser.add_argument("--camera-count", type=int, default=50)
    parser.add_argument("--processing-cost-seconds", type=float, default=0.02)
    parser.add_argument("--metrics-interval-seconds", type=float, default=0.5)
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--drain-timeout-seconds", type=float, default=90.0)
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument(
        "--admin-database-url",
        default=os.getenv("ADMIN_DATABASE_URL", DEFAULT_ADMIN_DSN),
    )
    parser.add_argument("--runs-dir", default=str(REPO_ROOT / "runs"))
    parser.add_argument("--topic", default="")
    parser.add_argument("--cleanup", action="store_true")
    return parser


def main(argv: Iterable[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        result = run_trial(args)
    except Exception as exc:
        print(f"run_trial: {safe_error(exc, args.admin_database_url)}", file=sys.stderr)
        return 2
    print(json.dumps({key: result.get(key) for key in (
        "run_id",
        "strategy",
        "status",
        "verdict",
        "analysis_counts",
        "drain",
    )}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
