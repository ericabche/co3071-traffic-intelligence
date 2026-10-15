"""The seam between your worker and Person 3's storage.

Keep this interface stable and the two of you can build in parallel. Person 3
replaces PostgresSink's internals; nothing in worker/main.py has to change.
"""

from __future__ import annotations

import threading
from typing import Protocol

from events.schema import TrafficEvent


class Sink(Protocol):
    """The contract every sink implements.

    A Protocol, not a base class: any object with these two methods satisfies
    it, so PostgresSink does not have to inherit from anything. Type checkers
    verify the shape; at runtime nothing is enforced.
    """

    def write(self, event: TrafficEvent) -> bool:
        """Persist one event.

        Returns True if the event was newly written, False if it was already
        there (a duplicate). That boolean is the duplicate count for the
        failure-recovery experiment, so do not swallow it.
        """
        ...

    def close(self) -> None:
        """Release whatever the sink holds open. Must tolerate being called
        twice -- main.py calls it from a finally block."""
        ...


class InMemorySink:
    """Stand-in so you can build and test before RDS exists.

    Deduplicates on event_id, exactly as the real table should.

    Caveat for long runs: _seen grows forever, roughly 100 bytes per event, so
    a run of several million events will eat noticeable memory. Fine for the
    experiments as scoped; if a run needs to be longer than that, switch to
    PostgresSink or cap the set.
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
            # Check-and-insert must be one atomic step. Two threads testing
            # membership before either inserts would both see "new" and both
            # count a write.
            if event.event_id in self._seen:
                self.duplicates += 1
                return False
            self._seen.add(event.event_id)
            self.written += 1
            return True

    def close(self) -> None:
        # Nothing to release -- defined so this class satisfies the Sink
        # protocol and can be swapped for PostgresSink without changes.
        pass


class PostgresSink:
    """Person 3 fills this in.

    The table should carry a UNIQUE constraint on event_id and the write should
    be an INSERT ... ON CONFLICT (event_id) DO NOTHING. That single constraint
    is what turns at-least-once delivery into an exactly-once *effect*: a
    reprocessed event after a crash is written once, not twice.

    Return True when a row was inserted and False when the conflict clause
    swallowed it -- in psycopg that is `cursor.rowcount == 1`. Returning True
    unconditionally would zero out the duplicate measurement.
    """

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        # Fail at construction rather than on the first event: a worker that
        # starts, consumes for a minute and then dies is harder to diagnose
        # than one that refuses to start.
        raise NotImplementedError(
            "PostgresSink is Person 3's component -- use InMemorySink until it lands"
        )

    def write(self, event: TrafficEvent) -> bool:  # pragma: no cover
        raise NotImplementedError

    def close(self) -> None:  # pragma: no cover
        raise NotImplementedError