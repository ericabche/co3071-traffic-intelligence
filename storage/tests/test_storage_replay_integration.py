from __future__ import annotations

import uuid

import pytest

from events.schema import TrafficEvent
from worker.sink import PostgresSink

pytestmark = pytest.mark.integration


def test_exact_replay_creates_one_row_and_counts_one_conflict(db, test_database_url):
    conn, cameras = db
    camera = f"replay-it-{uuid.uuid4()}"
    cameras.append(camera)
    event = TrafficEvent.new(
        camera_id=camera,
        sequence=1,
        event_type="overspeeding",
        severity="medium",
        confidence=0.9,
        location={"lat": 10.0, "lon": 106.0},
    )
    event.processed_at = "2026-01-01T00:00:01+00:00"
    event.processed_by = "worker-replay"

    first = PostgresSink(test_database_url)
    try:
        assert first.write(event) is True
    finally:
        first.close()

    # A separate sink instance replays the same event, as a worker would after
    # a crash between the database commit and the Kafka offset commit.
    second = PostgresSink(test_database_url)
    try:
        assert second.write(event) is False
    finally:
        second.close()

    assert first.written == 1
    assert first.duplicates == 0
    assert second.written == 0
    assert second.duplicates == 1

    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM events WHERE event_id = %s::uuid",
            (event.event_id,),
        )
        assert int(cur.fetchone()[0]) == 1
        cur.execute(
            "SELECT processed_by FROM events WHERE event_id = %s::uuid",
            (event.event_id,),
        )
        assert cur.fetchone()[0] == "worker-replay"
