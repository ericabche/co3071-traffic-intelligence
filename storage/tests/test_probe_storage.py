from __future__ import annotations

from storage.scripts.probe_storage import (
    ProbeRunner,
    categorize_error,
    load_jsonl,
    observe_endpoint,
    summarize_probe_records,
)


class FakeClock:
    def __init__(self):
        self.value = 0.0

    def __call__(self):
        return self.value

    def sleep(self, seconds):
        self.value += max(0.0, seconds)


class FakeSink:
    def __init__(self, results):
        self.results = list(results)
        self.seen_event_ids = []

    def write(self, event):
        self.seen_event_ids.append(event.event_id)
        if not self.results:
            raise AssertionError("unexpected extra sink.write")
        result = self.results.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result


class FakeReader:
    endpoint = "reader.example:5432/test"

    def __init__(self, delay=0.1, found=True):
        self.delay = delay
        self.found = found
        self.calls = []

    def observe(self, event_id, *, acknowledged_at, acknowledged_mono, clock, sleep):
        self.calls.append(event_id)
        return {
            "endpoint": self.endpoint,
            "configured": True,
            "available": True,
            "found": self.found,
            "probe_event_id": event_id,
            "acknowledged_at": acknowledged_at,
            "visibility_delay_seconds": self.delay if self.found else None,
            "error": None if self.found else "not visible before the timeout",
        }


def run_probe(results, *, duration=3.0, interval=1.0, reader=None):
    clock = FakeClock()
    sink = FakeSink(results)
    records = []
    runner = ProbeRunner(
        sink,
        run_id="run-1",
        interval_seconds=interval,
        duration_seconds=duration,
        reader=reader,
        emit=records.append,
        clock=clock,
        sleep=clock.sleep,
    )
    summary = runner.run()
    return runner, sink, summary, records


def test_probe_retries_same_event_id_until_acknowledged():
    runner, sink, summary, records = run_probe(
        [RuntimeError("down"), RuntimeError("still down"), True]
    )
    assert summary["attempts"] == 3
    assert summary["failed_attempts"] == 2
    assert summary["acknowledged"] == 1
    assert summary["inserted"] == 1
    assert summary["pending_event_id"] is None
    assert len(set(sink.seen_event_ids)) == 1
    assert sink.seen_event_ids == [sink.seen_event_ids[0]] * 3
    attempts = [r for r in records if r["kind"] == "write_attempt"]
    assert [r["attempt"] for r in attempts] == [1, 2, 3]
    acknowledged = [r for r in records if r["kind"] == "write_acknowledged"]
    assert len(acknowledged) == 1
    assert acknowledged[0]["outcome"] == "inserted"


def test_probe_moves_to_a_new_event_after_acknowledgement():
    runner, sink, summary, _ = run_probe([True, False], duration=1.5)
    assert summary["attempts"] == 2
    assert summary["inserted"] == 1
    assert summary["duplicates"] == 1
    assert len(set(sink.seen_event_ids)) == 2
    assert summary["pending_event_id"] is None


def test_probe_deadline_leaves_pending_event_visible():
    runner, sink, summary, records = run_probe(
        [RuntimeError("down"), RuntimeError("down")], duration=2.0
    )
    assert summary["attempts"] == 2
    assert summary["failed_attempts"] == 2
    assert summary["pending_event_id"] == sink.seen_event_ids[0]
    pending = [r for r in records if r["kind"] == "probe_pending"]
    assert len(pending) == 1
    assert pending[0]["attempts"] == 2


def test_probe_records_reader_visibility_or_explicit_unavailability():
    reader = FakeReader(delay=0.25)
    _, _, summary, records = run_probe([True], duration=1.0, reader=reader)
    assert summary["reader_configured"] is True
    visibility = [r for r in records if r["kind"] == "replica_visibility"]
    assert len(visibility) == 1
    assert visibility[0]["found"] is True
    assert visibility[0]["visibility_delay_seconds"] == 0.25

    _, _, summary2, records2 = run_probe([True], duration=1.0)
    assert summary2["reader_configured"] is False
    visibility2 = [r for r in records2 if r["kind"] == "replica_visibility"]
    assert visibility2[0]["configured"] is False
    assert visibility2[0]["available"] is False
    assert "READ_DATABASE_URL" in visibility2[0]["error"]


def test_summarize_probe_records_action_recovery_and_gaps():
    records = [
        {
            "ts": "2026-01-01T00:00:10+00:00",
            "run_id": "run-1",
            "kind": "action_requested",
            "action": "restart",
        },
        {
            "ts": "2026-01-01T00:00:11+00:00",
            "run_id": "run-1",
            "kind": "write_attempt",
            "probe_event_id": "a",
            "attempt": 1,
            "outcome": "error",
            "error_category": "operational",
            "monotonic_elapsed_seconds": 0.5,
        },
        {
            "ts": "2026-01-01T00:00:12+00:00",
            "run_id": "run-1",
            "kind": "write_attempt",
            "probe_event_id": "a",
            "attempt": 2,
            "outcome": "inserted",
            "monotonic_elapsed_seconds": 1.0,
        },
        {
            "ts": "2026-01-01T00:00:12+00:00",
            "run_id": "run-1",
            "kind": "write_acknowledged",
            "probe_event_id": "a",
            "outcome": "inserted",
            "acknowledged_at": "2026-01-01T00:00:12+00:00",
            "monotonic_elapsed_seconds": 1.0,
        },
        {
            "ts": "2026-01-01T00:00:15+00:00",
            "run_id": "run-1",
            "kind": "write_acknowledged",
            "probe_event_id": "b",
            "outcome": "inserted",
            "acknowledged_at": "2026-01-01T00:00:15+00:00",
            "monotonic_elapsed_seconds": 4.0,
        },
        {
            "ts": "2026-01-01T00:00:15+00:00",
            "run_id": "run-1",
            "kind": "replica_visibility",
            "probe_event_id": "b",
            "configured": False,
            "available": False,
            "found": False,
            "error": "READ_DATABASE_URL is not configured",
        },
        {
            "ts": "2026-01-01T00:00:16+00:00",
            "run_id": "run-1",
            "kind": "action_completed",
            "action": "restart",
            "exit_code": 0,
        },
    ]
    summary = summarize_probe_records(records)
    assert summary["attempts"] == 2
    assert summary["acknowledged"] == 2
    assert summary["failed_attempts"] == 1
    assert summary["events_with_retries"] == 1
    assert summary["max_attempts_for_one_event"] == 2
    assert summary["first_success_after_action_seconds"] == 2.0
    assert summary["first_success_after_action_completed_seconds"] is None
    assert summary["first_success_after_last_error_seconds"] == 0.5
    assert summary["success_gap_across_last_error_seconds"] is None
    assert summary["last_success_to_next_success_gap_basis"] == "probe_monotonic"
    assert summary["last_success_to_next_success_gaps_seconds"] == [3.0]
    assert summary["visibility_unavailable"] == 1
    assert summary["action_exit_code"] == 0


def test_error_categories_are_stable_and_safe():
    assert categorize_error(RuntimeError("boom")) == "RuntimeError"
    assert categorize_error(TimeoutError("timed out")) == "timeout"
    assert categorize_error(PermissionError("denied")) == "PermissionError"


def test_observe_endpoint_not_configured_does_not_connect():
    observation = observe_endpoint("", "writer")
    assert observation["configured"] is False
    assert observation["reachable"] is False
    assert observation["error"] == "not configured"


def test_load_jsonl_skips_blank_and_partial_lines(tmp_path):
    path = tmp_path / "probe.jsonl"
    path.write_text(
        '{"kind":"probe_started"}\n\n{broken\n{"kind":"probe_stopped"}\n',
        encoding="utf-8",
    )
    records, warnings = load_jsonl(path)
    assert [record["kind"] for record in records] == [
        "probe_started",
        "probe_stopped",
    ]
    assert len(warnings) == 1
