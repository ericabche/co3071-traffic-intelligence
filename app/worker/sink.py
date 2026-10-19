"""The boundary between the workers and the storage layer.

Keeping this interface fixed lets the worker and the database be built
independently: only PostgresSink's internals change when the real store
arrives, and nothing in worker/main.py moves.
"""

from __future__ import annotations

import threading
from typing import Protocol

from events.schema import TrafficEvent


class Sink(Protocol):
    """The contract every sink implements.

    A Protocol rather than a base class: any object with these two methods
    satisfies it, so an implementation need not inherit from anything. Type
    checkers verify the shape; nothing is enforced at runtime.
    """

    def write(self, event: TrafficEvent) -> bool:
        """Persist one event.

        Returns True when the event was newly written and False when it was
        already stored. That boolean is the duplicate count for the failure
        experiment, so an implementation must not always return True.
        """
        ...

    def close(self) -> None:
        """Release anything held open. Must tolerate being called twice."""
        ...


class InMemorySink:
    """Stand-in that lets the worker run before a database exists.

    Deduplicates on event_id exactly as the real table should.

    Two limits worth knowing. The set of seen ids grows without bound, so a
    run of several million events consumes noticeable memory. And because
    each worker holds its own instance, no worker can see what another has
    written — duplicates after a crash only become measurable once a shared
    store is in place.
    """

    def __init__(self) -> None:
        self._seen: set[str] = set()
        # The worker loop is single-threaded today, so this lock is never
        # contended. It is here so that moving to a thread pool later cannot
        # silently corrupt the counters.
        self._lock = threading.Lock()
        self.written = 0
        self.duplicates = 0

    def write(self, event: TrafficEvent) -> bool:
        with self._lock:
            # Check and insert must be one atomic step: two threads testing
            # membership before either inserts would both count a write.
            if event.event_id in self._seen:
                self.duplicates += 1
                return False
            self._seen.add(event.event_id)
            self.written += 1
            return True

    def close(self) -> None:
        # Nothing to release. Defined so this class satisfies Sink and can be
        # swapped for PostgresSink without any other change.
        pass


class PostgresSink:
    """The real store. Not yet implemented.

    The events table needs a UNIQUE constraint on event_id, and the write
    should be an INSERT ... ON CONFLICT (event_id) DO NOTHING. That single
    constraint is what turns at-least-once delivery into an exactly-once
    effect: an event reprocessed after a crash is stored once, not twice.

    write must return whether a row was actually inserted — in psycopg,
    cursor.rowcount == 1. Returning True unconditionally would zero out the
    duplicate measurement.
    """

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        # Fails at construction rather than on the first event: a worker that
        # runs for a minute and then dies is harder to diagnose than one that
        # refuses to start.
        raise NotImplementedError(
            "PostgresSink is not implemented yet — use InMemorySink"
        )

    def write(self, event: TrafficEvent) -> bool:  # pragma: no cover
        raise NotImplementedError

    def close(self) -> None:  # pragma: no cover
        raise NotImplementedError
