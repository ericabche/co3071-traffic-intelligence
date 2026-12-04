#!/usr/bin/env python3
"""Break a partition takeover into detection, catch-up and total outage.

No single metrics file holds the answer, because a surviving worker cannot
observe when another worker died. Merging the files does. For every partition
that changed hands this reports:

    detection   from the old owner's last processed event to the new owner's
                assignment. This is Kafka noticing the worker is gone, and it
                is bounded by session.timeout.ms. It is the figure that
                belongs in the report.
    catch-up    from that assignment to the new owner's first processed event
                on the partition. Depends on how backlogged the new owner
                already was, so it describes load rather than failure
                handling.
    outage      the two together: how long nothing was processed there.

Transitions are labelled by cause. A worker that logged worker_stopped shut
down cleanly, so partitions leaving it are an ordinary rebalance — a join or
a Ctrl-C — rather than a crash. Only rows marked CRASH measure recovery.

Usage:
    python scripts/analyze_recovery.py runs/worker-1.jsonl runs/worker-2.jsonl

Resolution is METRICS_INTERVAL_SECONDS, since progress is only written on each
flush. 0.5 is a reasonable setting for this experiment.
"""

from __future__ import annotations

import json
import sys
from collections import defaultdict
from datetime import datetime


def to_epoch(iso_ts: str) -> float:
    """Convert a record's ISO timestamp to epoch seconds.

    Assignment records carry only the ISO timestamp while progress entries
    carry epoch seconds, and the two have to be compared.
    """
    return datetime.fromisoformat(iso_ts).timestamp()


def load(paths: list[str]) -> list[dict]:
    """Read every file into one list, skipping lines that will not parse.

    A worker killed with -9 can leave a half-written final line, so a bad line
    is expected rather than exceptional.
    """
    records = []
    for path in paths:
        with open(path, encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError:
                    print(f"  (skipped unparseable line in {path})", file=sys.stderr)
    return records


def analyze(records: list[dict]) -> dict:
    """Turn merged metric records into the takeover rows and who crashed.

    Separated from main so the analysis can be tested without going through
    the printed table: this function produces the report's headline number,
    so it is the part that has to be verifiable.

    Returns a dict with:
        workers   every worker id seen
        crashed   those with no worker_stopped record
        rows      one entry per partition handover, each carrying last_old,
                  first_new, assigned_at and whether it was a crash
    """
    # partition -> [(epoch, worker)], one entry per reported progress value.
    timeline: dict[int, list[tuple[float, str]]] = defaultdict(list)
    # (partition, worker) -> [(epoch, rebalance_execution_seconds)] for each
    # assignment in which that worker gained the partition.
    gains: dict[tuple[int, str], list[tuple[float, float | None]]] = defaultdict(list)
    # Workers that logged a clean shutdown. Anything else was killed.
    stopped_cleanly: set[str] = set()
    workers: set[str] = set()

    for rec in records:
        kind = rec.get("kind")
        worker = rec.get("worker_id") or rec.get("source")
        if worker:
            workers.add(worker)

        if kind == "sample":
            for part, prog in (rec.get("partition_progress") or {}).items():
                ts = prog.get("last_processed_epoch")
                if ts is not None:
                    timeline[int(part)].append((ts, worker))
        elif kind == "partitions_assigned":
            # Always present in a real metrics file; guarded so a truncated
            # line cannot abort the whole analysis.
            if "ts" not in rec:
                continue
            at = to_epoch(rec["ts"])
            for part in rec.get("gained_partitions") or []:
                gains[(int(part), worker)].append(
                    (at, rec.get("rebalance_execution_seconds"))
                )
        elif kind == "worker_stopped":
            stopped_cleanly.add(worker)

    crashed = workers - stopped_cleanly

    # When each worker was last seen processing anything. A worker that later
    # crashed also lost partitions at the start, when the other worker joined,
    # and those are ordinary rebalances. Only a handover at the very end of a
    # worker's life is a crash takeover.
    last_seen: dict[str, float] = {}
    for part_entries in timeline.values():
        for ts, worker in part_entries:
            last_seen[worker] = max(last_seen.get(worker, 0.0), ts)

    # The final flush writes slightly different timestamps per partition, so
    # the end of a worker's life is a window rather than an instant.
    DEATH_WINDOW = 2.0

    rows = []
    for part in sorted(timeline):
        entries = sorted(timeline[part])
        prev_ts, prev_worker = entries[0]
        for ts, worker in entries[1:]:
            if worker != prev_worker:
                # The assignment that handed this partition to the new owner:
                # the last gain recorded at or before the first event it
                # processed there.
                assigned_at = None
                rebalance = None
                for at, exec_s in gains.get((part, worker), []):
                    if at <= ts + 0.001:
                        assigned_at, rebalance = at, exec_s
                rows.append(
                    {
                        "partition": part,
                        "from": prev_worker,
                        "to": worker,
                        "last_old": prev_ts,
                        "first_new": ts,
                        "assigned_at": assigned_at,
                        "rebalance": rebalance,
                        "crash": (
                            prev_worker in crashed
                            and prev_ts >= last_seen[prev_worker] - DEATH_WINDOW
                        ),
                    }
                )
            prev_ts, prev_worker = ts, worker

    return {"workers": workers, "crashed": crashed, "rows": rows}


def main(paths: list[str]) -> int:
    records = load(paths)
    if not records:
        print("No records found.", file=sys.stderr)
        return 1

    result = analyze(records)
    workers, crashed, rows = result["workers"], result["crashed"], result["rows"]

    if not rows:
        print("No partition changed hands. Did a worker actually die?")
        return 0

    print(f"Workers seen: {', '.join(sorted(workers))}")
    print(f"Crashed (no clean shutdown logged): {', '.join(sorted(crashed)) or 'none'}")
    print()
    print(f"{'part':>4}  {'from -> to':<22} {'cause':<9} "
          f"{'detect':>8} {'catchup':>8} {'outage':>8}")
    print("-" * 68)

    # Crashes first: they are the rows the experiment is about.
    for row in sorted(rows, key=lambda r: (not r["crash"], r["partition"])):
        total = row["first_new"] - row["last_old"]
        if row["assigned_at"] is not None:
            detect = row["assigned_at"] - row["last_old"]
            catchup = row["first_new"] - row["assigned_at"]
            detect_s, catchup_s = f"{detect:7.2f}s", f"{catchup:7.2f}s"
        else:
            # No matching gain record, which means the partition moved during
            # a rebalance this worker did not report as a gain.
            detect_s, catchup_s = "      -", "      -"
        print(
            f"{row['partition']:>4}  {row['from'] + ' -> ' + row['to']:<22} "
            f"{'CRASH' if row['crash'] else 'rebalance':<9} "
            f"{detect_s:>8} {catchup_s:>8} {total:7.2f}s"
        )

    crash_rows = [r for r in rows if r["crash"] and r["assigned_at"] is not None]
    if crash_rows:
        detections = [r["assigned_at"] - r["last_old"] for r in crash_rows]
        print("-" * 68)
        print(
            f"Failure detection over {len(detections)} crashed partition(s): "
            f"min {min(detections):.2f}s  max {max(detections):.2f}s  "
            f"mean {sum(detections) / len(detections):.2f}s"
        )
        print("Detection is what session.timeout.ms buys. Catch-up reflects load")
        print("rather than failure handling, so report the two separately.")

    return 0


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(2)
    sys.exit(main(sys.argv[1:]))
