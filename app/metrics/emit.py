"""Structured metric lines -- one JSON object per line.

Person 3 runs the experiments but cannot produce any numbers unless this code
emits them. Agree the field names with them before the integration phase.
"""

from __future__ import annotations

import json
import sys
import threading
import time
from datetime import datetime, timezone


class MetricsEmitter:
    def __init__(self, source: str, path: str = "", interval_seconds: float = 2.0):
        self.source = source
        self.interval_seconds = interval_seconds
        self._handle = open(path, "a", encoding="utf-8") if path else sys.stdout
        self._owns_handle = bool(path)
        self._lock = threading.Lock()
        self._counters: dict[str, float] = {}
        self._last_flush = time.perf_counter()

    def event(self, kind: str, **fields) -> None:
        """Emit one discrete occurrence immediately.

        Use for things that happen once and matter: a rebalance, a detected
        duplicate, a worker start or stop.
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
        """Add to a counter that gets flushed as a rate on an interval."""
        with self._lock:
            self._counters[name] = self._counters.get(name, 0.0) + value

    def maybe_flush(self, **extra) -> None:
        """Call this inside the main loop; it flushes when the interval elapses."""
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
