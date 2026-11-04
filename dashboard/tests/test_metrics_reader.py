"""Pure metrics-reader tests: health, warnings, intervals and partitions."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from dashboard.metrics_reader import (
    STATE_ACTIVE,
    STATE_STALE,
    STATE_STOPPED,
    STATE_UNKNOWN,
    read_metrics,
)

BASE = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


def _record(ts: datetime, kind: str, source: str = "worker-1", **fields):
    return {
        "ts": ts.isoformat(),
        "source": source,
        "kind": kind,
        **fields,
    }


def _write_jsonl(path, records) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record) + "\n")


def _sample(
    ts: datetime,
    *,
    processed: float,
    duplicates: float = 0,
    window: float = 2.0,
    source: str = "worker-1",
    **fields,
):
    return _record(
        ts,
        "sample",
        source,
        window_seconds=window,
        processed_total=processed,
        duplicates_suppressed_total=duplicates,
        processed_per_second=processed / window,
        duplicates_suppressed_per_second=duplicates / window,
        **fields,
    )


def test_active_worker_rates_partitions_and_strategy(tmp_path):
    path = tmp_path / "worker-1.jsonl"
    _write_jsonl(
        path,
        [
            _record(BASE, "worker_started", commit_strategy="effectively_once"),
            _record(BASE + timedelta(seconds=1), "partitions_assigned", partitions=[0, 1]),
            _sample(BASE + timedelta(seconds=2), processed=10, duplicates=2),
            _record(BASE + timedelta(seconds=3), "partitions_revoked", partitions=[1]),
            _sample(BASE + timedelta(seconds=4), processed=20, duplicates=4),
        ],
    )

    snapshot = read_metrics(
        str(path),
        now=BASE + timedelta(seconds=4),
        interval_seconds=2,
        rate_window_seconds=60,
    )

    assert snapshot.overall_state == STATE_ACTIVE
    worker = snapshot.workers[0]
    assert worker.state == STATE_ACTIVE
    assert worker.strategy == "effectively_once"
    assert worker.partitions == (0,)
    assert worker.processed_window_total == 30
    assert worker.duplicates_window_total == 6
    assert worker.rate_window_observed_seconds == 4
    assert worker.processed_per_second == 7.5
    assert worker.duplicates_per_second == 1.5
    assert worker.suppressed_duplicate_ratio == 0.2
    assert worker.last_sample_processed_per_second == 10.0
    assert snapshot.warning_count == 0


def test_interval_totals_are_window_counts_not_lifetime_totals(tmp_path):
    path = tmp_path / "worker-1.jsonl"
    _write_jsonl(
        path,
        [
            _sample(BASE, processed=10, window=2.0),
            _sample(BASE + timedelta(seconds=2), processed=10, window=2.0),
        ],
    )

    snapshot = read_metrics(
        str(path),
        now=BASE + timedelta(seconds=2),
        interval_seconds=2,
        rate_window_seconds=60,
    )
    worker = snapshot.workers[0]

    # Two 5/s intervals combine to 5/s. Summing the stored per_second values
    # would wrongly produce 10/s, and summing the *_total values as if they
    # were lifetime counters would do the same.
    assert worker.processed_per_second == 5.0
    assert worker.processed_window_total == 20
    assert worker.rate_window_observed_seconds == 4


def test_unequal_windows_are_weighted_by_observed_seconds(tmp_path):
    path = tmp_path / "worker-1.jsonl"
    _write_jsonl(
        path,
        [
            _sample(BASE, processed=10, window=2.0),
            _sample(BASE + timedelta(seconds=2), processed=30, window=3.0),
        ],
    )

    snapshot = read_metrics(
        str(path),
        now=BASE + timedelta(seconds=2),
        interval_seconds=2,
        rate_window_seconds=60,
    )
    worker = snapshot.workers[0]

    # 40 counts / 5 observed seconds, not the unweighted average of 5 and 10.
    assert worker.processed_per_second == 8.0


def test_stale_worker_is_not_called_crashed(tmp_path):
    path = tmp_path / "worker-1.jsonl"
    _write_jsonl(path, [_sample(BASE, processed=10)])

    snapshot = read_metrics(
        str(path),
        now=BASE + timedelta(seconds=20),
        interval_seconds=2,
        rate_window_seconds=5,
    )
    worker = snapshot.workers[0]

    assert worker.state == STATE_STALE
    assert "does not prove" in worker.state_detail
    assert worker.processed_per_second is None
    assert snapshot.stale_after_seconds == 6.0


def test_stopped_worker_state_comes_from_stop_record(tmp_path):
    path = tmp_path / "worker-1.jsonl"
    _write_jsonl(
        path,
        [
            _record(BASE, "worker_started", commit_strategy="at_least_once"),
            _sample(BASE + timedelta(seconds=2), processed=4),
            _record(BASE + timedelta(seconds=3), "worker_stopped", written=4),
        ],
    )

    snapshot = read_metrics(
        str(path),
        now=BASE + timedelta(seconds=4),
        interval_seconds=2,
    )
    assert snapshot.workers[0].state == STATE_STOPPED
    assert snapshot.workers[0].partitions == ()


def test_missing_glob_is_unknown_with_warning():
    snapshot = read_metrics("", now=BASE)
    assert snapshot.overall_state == STATE_UNKNOWN
    assert snapshot.workers == ()
    assert snapshot.warning_count == 1
    assert "not configured" in snapshot.warnings[0].message


def test_empty_file_is_unknown_with_warning(tmp_path):
    path = tmp_path / "empty.jsonl"
    path.write_text("", encoding="utf-8")

    snapshot = read_metrics(str(path), now=BASE)
    assert snapshot.overall_state == STATE_UNKNOWN
    assert snapshot.warning_count == 1
    assert "empty" in snapshot.warnings[0].message


def test_malformed_partial_and_blank_lines_are_tolerated(tmp_path):
    path = tmp_path / "mixed.jsonl"
    valid_start = json.dumps(_record(BASE, "worker_started"))
    valid_sample = json.dumps(_sample(BASE + timedelta(seconds=2), processed=6))
    path.write_text(
        "\n".join(
            [
                "",
                valid_start,
                "{not json",
                '{"ts": "2026-01-01T12:00:01+00:00", "source": "worker-1"}',
                "[]",
                valid_sample,
                '{"ts": "2026-01-01T12:00:03+00:00", "source": "worker-1", "kind": "sample"',
            ]
        ),
        encoding="utf-8",
    )

    snapshot = read_metrics(
        str(path),
        now=BASE + timedelta(seconds=2),
        interval_seconds=2,
    )

    assert len(snapshot.workers) == 1
    assert snapshot.workers[0].sample_count == 1
    assert snapshot.warning_count >= 4
    assert snapshot.total_records == 2


def test_missing_optional_fields_are_tolerated(tmp_path):
    path = tmp_path / "sparse.jsonl"
    _write_jsonl(
        path,
        [
            {
                "ts": BASE.isoformat(),
                "source": "worker-1",
                "kind": "worker_started",
            },
            {
                "ts": (BASE + timedelta(seconds=2)).isoformat(),
                "source": "worker-1",
                "kind": "sample",
                "window_seconds": 2,
                "processed_total": 2,
            },
        ],
    )

    snapshot = read_metrics(str(path), now=BASE + timedelta(seconds=2))
    worker = snapshot.workers[0]
    assert worker.strategy is None
    assert worker.partitions == ()
    assert worker.processed_per_second == 1.0
    assert snapshot.warning_count == 0


def test_repeated_reads_do_not_accumulate(tmp_path):
    path = tmp_path / "worker-1.jsonl"
    _write_jsonl(
        path,
        [
            _sample(BASE, processed=10),
            _sample(BASE + timedelta(seconds=2), processed=10),
        ],
    )

    first = read_metrics(
        str(path),
        now=BASE + timedelta(seconds=2),
        interval_seconds=2,
    )
    second = read_metrics(
        str(path),
        now=BASE + timedelta(seconds=2),
        interval_seconds=2,
    )

    assert first.workers[0].processed_window_total == 20
    assert second.workers[0].processed_window_total == 20
    assert second.workers[0].processed_per_second == 5.0
    assert second.warning_count == first.warning_count


def test_assign_and_revoke_track_current_not_historical_partitions(tmp_path):
    path = tmp_path / "worker-1.jsonl"
    _write_jsonl(
        path,
        [
            _record(BASE, "partitions_assigned", partitions=[0, 1, 2]),
            _record(BASE + timedelta(seconds=1), "partitions_revoked", partitions=[1]),
            _record(BASE + timedelta(seconds=2), "partitions_assigned", partitions=[0, 2]),
            _record(BASE + timedelta(seconds=3), "partitions_revoked", partitions=[2]),
        ],
    )

    snapshot = read_metrics(str(path), now=BASE + timedelta(seconds=4))
    assert snapshot.workers[0].partitions == (0,)


def test_partition_progress_is_fallback_when_no_assign_records(tmp_path):
    path = tmp_path / "worker-1.jsonl"
    _write_jsonl(
        path,
        [
            _sample(
                BASE,
                processed=2,
                partition_progress={
                    "0": {"last_processed_epoch": 1, "last_offset": 4},
                    "3": {"last_processed_epoch": 2, "last_offset": 9},
                },
            )
        ],
    )

    snapshot = read_metrics(str(path), now=BASE)
    assert snapshot.workers[0].partitions == (0, 3)


def test_selected_glob_only_reads_that_run(tmp_path):
    _write_jsonl(
        tmp_path / "run-a" / "worker-1.jsonl",
        [_sample(BASE, processed=2, source="run-a-worker")],
    )
    _write_jsonl(
        tmp_path / "run-b" / "worker-1.jsonl",
        [_sample(BASE, processed=99, source="run-b-worker")],
    )

    snapshot = read_metrics(
        str(tmp_path / "run-a" / "*.jsonl"),
        now=BASE,
    )
    assert [worker.source for worker in snapshot.workers] == ["run-a-worker"]
    assert snapshot.workers[0].processed_window_total == 2


def test_invalid_sample_window_is_warned_but_heartbeat_remains(tmp_path):
    path = tmp_path / "worker-1.jsonl"
    _write_jsonl(
        path,
        [
            _record(
                BASE,
                "sample",
                window_seconds=0,
                processed_total=10,
            )
        ],
    )

    snapshot = read_metrics(
        str(path),
        now=BASE,
        interval_seconds=2,
    )
    worker = snapshot.workers[0]
    assert worker.state == STATE_ACTIVE
    assert worker.processed_per_second is None
    assert worker.last_sample_processed_per_second is None
    assert snapshot.warning_count == 1
