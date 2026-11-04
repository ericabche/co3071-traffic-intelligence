from __future__ import annotations

import uuid
from datetime import datetime, timezone

from storage.scripts.benchmark_dashboard import TtlCache, generate_rows, timing_stats
from storage.scripts.util import percentile


def test_percentile_nearest_rank_and_timing_stats():
    assert percentile([1, 2, 3, 4], 0.5) == 2
    assert percentile([1, 2, 3, 4], 0.95) == 4
    stats = timing_stats([0.001, 0.002, 0.003, 1.0])
    assert stats["count"] == 4
    assert stats["min_ms"] == 1.0
    assert stats["max_ms"] == 1000.0
    assert stats["p50_ms"] == 2.0
    assert stats["p95_ms"] == 1000.0


def test_ttl_cache_hits_and_expires_without_scanning():
    now = {"value": 0.0}
    calls = {"count": 0}

    def loader():
        calls["count"] += 1
        return f"value-{calls['count']}"

    cache = TtlCache(2.0, clock=lambda: now["value"])
    assert cache.get_or_call("key", loader) == "value-1"
    assert cache.get_or_call("key", loader) == "value-1"
    assert cache.hits == 1
    now["value"] = 2.1
    assert cache.get_or_call("key", loader) == "value-2"
    assert cache.misses == 2


def test_generate_rows_are_valid_and_uniquely_keyed():
    anchor = datetime(2026, 1, 1, tzinfo=timezone.utc)
    rows = list(generate_rows(100, anchor=anchor, seed=7, camera_count=5))
    assert len(rows) == 100
    event_ids = [row[0] for row in rows]
    assert len(set(event_ids)) == 100
    for event_id in event_ids:
        uuid.UUID(event_id)
    camera_sequences = [(row[1], row[2]) for row in rows]
    assert len(set(camera_sequences)) == 100
    assert {row[3] for row in rows} <= {
        "accident",
        "overspeeding",
        "no_helmet",
        "wrong_way",
        "illegal_stop",
    }
    assert all(0.0 <= row[6] <= 1.0 for row in rows)
