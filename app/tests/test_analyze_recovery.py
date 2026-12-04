"""Tests for the recovery analysis.

This script produces the headline number of the failure experiment, and no
single worker's metrics file can be checked against it by hand: the whole
point is that detection is only visible once two files are merged. So the
arithmetic is pinned here instead.

Two earlier versions of this analysis were wrong in ways that looked
plausible — one measured the rebalance instead of the detection, the other
counted a startup rebalance as a crash — which is why both distinctions have
a test.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from scripts.analyze_recovery import analyze, load, to_epoch

BASE = 1_792_084_764.0


def _iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat()


def _sample(worker: str, at: float, progress: dict[int, float]) -> dict:
    """One metrics sample reporting when each partition was last handled."""
    return {
        "ts": _iso(at),
        "source": worker,
        "kind": "sample",
        "worker_id": worker,
        "partition_progress": {
            str(part): {"last_processed_epoch": ts, "last_offset": int(ts)}
            for part, ts in progress.items()
        },
    }


def _assigned(worker: str, at: float, partitions: list[int], gained: list[int],
              rebalance: float | None = None) -> dict:
    return {
        "ts": _iso(at),
        "source": worker,
        "kind": "partitions_assigned",
        "worker_id": worker,
        "partitions": partitions,
        "gained_partitions": gained,
        "rebalance_execution_seconds": rebalance,
    }


def _stopped(worker: str, at: float) -> dict:
    return {"ts": _iso(at), "source": worker, "kind": "worker_stopped", "worker_id": worker}


@pytest.fixture()
def crash_run() -> list[dict]:
    """A two-worker run where worker-2 is killed and worker-1 takes over.

    Laid out so the expected numbers are exact: worker-2 last handles
    partition 2 at t+50, worker-1 is assigned it at t+60.8 (10.8 s of missed
    heartbeats) and first processes it at t+80 (19.2 s of catch-up).
    """
    records = [
        _assigned("worker-2", BASE, [0, 1, 2, 3], [0, 1, 2, 3]),
        _sample("worker-2", BASE + 1, {0: BASE + 1, 1: BASE + 1, 2: BASE + 1, 3: BASE + 1}),
        # worker-1 joins; worker-2 keeps 2 and 3.
        _assigned("worker-2", BASE + 3, [2, 3], [], rebalance=0.007),
        _assigned("worker-1", BASE + 3, [0, 1], [0, 1], rebalance=None),
        _sample("worker-1", BASE + 10, {0: BASE + 10, 1: BASE + 10}),
        _sample("worker-2", BASE + 50, {2: BASE + 50, 3: BASE + 50}),
        # worker-2 is killed here: no further records and no worker_stopped.
        _assigned("worker-1", BASE + 60.8, [0, 1, 2, 3], [2, 3], rebalance=0.014),
        _sample("worker-1", BASE + 80, {0: BASE + 80, 1: BASE + 80, 2: BASE + 80, 3: BASE + 80}),
        _stopped("worker-1", BASE + 90),
    ]
    return records


def _row(result: dict, partition: int) -> dict:
    matches = [r for r in result["rows"] if r["partition"] == partition and r["crash"]]
    assert len(matches) == 1, f"expected one crash row for partition {partition}"
    return matches[0]


def test_the_worker_without_a_stop_record_is_the_crashed_one(crash_run):
    result = analyze(crash_run)

    assert result["crashed"] == {"worker-2"}
    assert result["workers"] == {"worker-1", "worker-2"}


def test_detection_is_measured_to_the_assignment_not_the_first_event(crash_run):
    """Detection ends when Kafka hands the partition over.

    Measuring it to the new owner's first processed event instead would fold
    in however backlogged that worker already was, which is load rather than
    failure handling.
    """
    row = _row(analyze(crash_run), 2)

    assert row["assigned_at"] - row["last_old"] == pytest.approx(10.8, abs=0.01)


def test_catch_up_is_the_rest_of_the_outage(crash_run):
    row = _row(analyze(crash_run), 2)

    detection = row["assigned_at"] - row["last_old"]
    catch_up = row["first_new"] - row["assigned_at"]
    outage = row["first_new"] - row["last_old"]

    assert catch_up == pytest.approx(19.2, abs=0.01)
    assert detection + catch_up == pytest.approx(outage, abs=0.001)


def test_both_orphaned_partitions_report_the_same_detection(crash_run):
    """Detection is a property of the dead worker, not of one partition."""
    result = analyze(crash_run)

    detections = {
        round(_row(result, part)["assigned_at"] - _row(result, part)["last_old"], 2)
        for part in (2, 3)
    }

    assert detections == {10.8}


def test_the_startup_rebalance_is_not_counted_as_a_crash(crash_run):
    """worker-2 also lost partitions 0 and 1 when worker-1 joined.

    It did crash later, so a per-worker crash flag would mislabel that
    handover. Only a takeover at the end of a worker's life is a crash.
    """
    result = analyze(crash_run)

    join_rows = [r for r in result["rows"] if r["partition"] in (0, 1)]

    assert join_rows, "the join handover should still be reported"
    assert all(r["crash"] is False for r in join_rows)


def test_a_clean_shutdown_is_never_a_crash():
    """Ctrl-C leaves the group politely, so its handover is an ordinary one."""
    records = [
        _assigned("worker-a", BASE, [0], [0]),
        _sample("worker-a", BASE + 1, {0: BASE + 1}),
        _stopped("worker-a", BASE + 2),
        _assigned("worker-b", BASE + 2.1, [0], [0], rebalance=0.01),
        _sample("worker-b", BASE + 3, {0: BASE + 3}),
        _stopped("worker-b", BASE + 4),
    ]

    result = analyze(records)

    assert result["crashed"] == set()
    assert all(r["crash"] is False for r in result["rows"])


def test_a_partition_that_never_moved_produces_no_row():
    records = [
        _assigned("worker-a", BASE, [0], [0]),
        _sample("worker-a", BASE + 1, {0: BASE + 1}),
        _sample("worker-a", BASE + 2, {0: BASE + 2}),
    ]

    assert analyze(records)["rows"] == []


def test_rebalance_duration_is_reported_separately_from_detection(crash_run):
    """The two differ by three orders of magnitude; conflating them was the
    original bug this analysis exists to avoid."""
    row = _row(analyze(crash_run), 2)

    assert row["rebalance"] == pytest.approx(0.014)
    assert row["assigned_at"] - row["last_old"] > 10


def test_an_assignment_without_a_timestamp_is_skipped_not_fatal():
    """A worker killed mid-write can leave a record missing fields."""
    records = [
        {"source": "worker-a", "kind": "partitions_assigned", "worker_id": "worker-a",
         "gained_partitions": [0]},
        _sample("worker-a", BASE + 1, {0: BASE + 1}),
    ]

    assert analyze(records)["rows"] == []


def test_load_skips_an_unparseable_trailing_line(tmp_path, capsys):
    """kill -9 can truncate the final line of a metrics file."""
    path = tmp_path / "worker-1.jsonl"
    path.write_text(
        '{"kind": "sample", "worker_id": "worker-1"}\n'
        "\n"
        '{"kind": "sample", "worker_i',
        encoding="utf-8",
    )

    records = load([str(path)])

    assert len(records) == 1
    assert "skipped unparseable line" in capsys.readouterr().err


def test_to_epoch_matches_the_progress_timestamps():
    """Assignment records carry ISO timestamps, progress carries epoch
    seconds, and detection is the difference between the two."""
    assert to_epoch(_iso(BASE)) == pytest.approx(BASE, abs=0.001)


def test_a_regained_partition_uses_the_latest_assignment():
    """A worker can be given the same partition twice in one run.

    worker-a starts alone with both partitions, gives partition 1 away when
    worker-b joins, and takes it back when worker-b is killed. Detection has
    to be measured from the second assignment; using the first would date the
    handover to the start of the run and report a minute-long outage that
    never happened.
    """
    records = [
        _assigned("worker-a", BASE, [0, 1], [0, 1]),
        _sample("worker-a", BASE + 1, {0: BASE + 1, 1: BASE + 1}),
        # worker-b joins and takes partition 1.
        _assigned("worker-a", BASE + 2, [0], [], rebalance=0.01),
        _assigned("worker-b", BASE + 2, [1], [1], rebalance=0.01),
        _sample("worker-b", BASE + 40, {1: BASE + 40}),
        # worker-b is killed; worker-a is given partition 1 back.
        _assigned("worker-a", BASE + 50.5, [0, 1], [1], rebalance=0.02),
        _sample("worker-a", BASE + 55, {0: BASE + 55, 1: BASE + 55}),
        _stopped("worker-a", BASE + 60),
    ]

    row = _row(analyze(records), 1)

    assert row["assigned_at"] - row["last_old"] == pytest.approx(10.5, abs=0.01)
    assert row["rebalance"] == pytest.approx(0.02)
