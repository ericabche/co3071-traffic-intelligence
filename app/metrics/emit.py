"""Structured measurement output — one JSON object per line.

The experiments have no numbers unless this runs, so every process writes
through it. JSON lines are used because a run can be read straight into
pandas, and because a merged set of files stays parseable even when one
worker was killed mid-write.

Two kinds of record are emitted:

    kind="<name>"   a discrete occurrence, written immediately
    kind="sample"   counters converted to rates, flushed on an interval
"""

from __future__ import annotations

import json
import sys
import threading
import time
from datetime import datetime, timezone


class MetricsEmitter:
    """Collects counters and writes records to a file or to stdout.

    source names the process in every record it writes, which is what lets
    several workers' files be merged and told apart afterwards.
    """

    def __init__(self, source: str, path: str = "", interval_seconds: float = 2.0):
        self.source = source
        self.interval_seconds = interval_seconds
        self._handle = open(path, "a", encoding="utf-8") if path else sys.stdout
        # Only a file opened here gets closed here; stdout is not ours.
        self._owns_handle = bool(path)
        self._lock = threading.Lock()
        self._counters: dict[str, float] = {}
        self._last_flush = time.perf_counter()

    def event(self, kind: str, **fields) -> None:
        """Write one record immediately.

        For occurrences that matter individually: a rebalance, a worker
        starting or stopping. Flushed on every call, so a record survives the
        process being killed a moment later.
        """
        record = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "source": self.source,
            "kind": kind,
            **fields,
        }
        with self._lock:
            self._handle.write(json.dumps(record) + "\n")
            self._handle.flush()

    def count(self, name: str, value: float = 1.0) -> None:
        """Add to a counter that maybe_flush turns into a rate."""
        with self._lock:
            self._counters[name] = self._counters.get(name, 0.0) + value

    def maybe_flush(self, **extra) -> None:
        """Emit a sample if the interval has elapsed; otherwise do nothing.

        Called from the main loop on every pass, so the caller does not need
        its own timer. Counters reset on each flush, which is what makes the
        rates per-window rather than cumulative.
        """
        now = time.perf_counter()
        if now - self._last_flush < self.interval_seconds:
            return

        with self._lock:
            elapsed = now - self._last_flush
            rates = {f"{k}_per_second": round(v / elapsed, 2) for k, v in self._counters.items()}
            totals = {f"{k}_total": v for k, v in self._counters.items()}
            self._counters.clear()
            self._last_flush = now

        self.event("sample", window_seconds=round(elapsed, 3), **rates, **totals, **extra)

    def close(self) -> None:
        if self._owns_handle:
            self._handle.close()
