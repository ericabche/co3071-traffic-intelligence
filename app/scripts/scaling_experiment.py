#!/usr/bin/env python3
"""Worker scaling: throughput with 1..N workers on one partitioned topic.

Each step drains the same pre-filled backlog with a fresh consumer group, so
every step starts from offset 0 and the producer cannot be the bottleneck.
Fill the backlog first (see the README), then from app/:

    python scripts/scaling_experiment.py --workers 1 2 3 4 5 6

Writes runs/scaling-<ts>/results.csv. With 4 partitions the curve should
rise to 4 workers and go flat after: a fifth worker gets no partition.

Workers use whatever sink DATABASE_URL selects (InMemorySink when unset),
so say in the report which one the numbers were measured with.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path


def throughput(paths: list[Path], start: float, end: float) -> float:
    """Events/s summed over all workers, counting only samples in (start, end]."""
    processed = 0.0
    for path in paths:
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            if rec.get("kind") != "sample":
                continue
            ts = datetime.fromisoformat(rec["ts"]).timestamp()
            if start < ts <= end:  # a sample covers the window ending at ts
                processed += rec.get("processed_total", 0)
    return processed / (end - start)


def run_step(n: int, args, run_dir: Path) -> float:
    group = f"scaling-{run_dir.name}-w{n}"
    paths = [run_dir / f"w{n}-worker-{i}.jsonl" for i in range(1, n + 1)]
    procs = []
    for i, path in enumerate(paths, start=1):
        env = {
            **os.environ,
            "TOPIC": args.topic,
            "CONSUMER_GROUP": group,
            "WORKER_ID": f"w{n}-worker-{i}",
            "METRICS_PATH": str(path),
            "METRICS_INTERVAL_SECONDS": "1",
        }
        procs.append(subprocess.Popen([sys.executable, "-m", "worker.main"], env=env))

    # The warm-up excludes the initial group join and assignment.
    time.sleep(args.warmup)
    start = time.time()
    time.sleep(args.seconds)
    end = time.time()

    for p in procs:
        p.terminate()
    for p in procs:
        p.wait(timeout=30)
    return throughput(paths, start, end)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 2, 3, 4, 5, 6])
    parser.add_argument("--topic", default=os.getenv("TOPIC", "traffic-events"))
    parser.add_argument("--seconds", type=float, default=30.0, help="measured window")
    parser.add_argument("--warmup", type=float, default=10.0)
    args = parser.parse_args()

    run_dir = Path("runs") / f"scaling-{int(time.time())}"
    run_dir.mkdir(parents=True)
    rows = []
    for n in args.workers:
        rate = run_step(n, args, run_dir)
        rows.append({"workers": n, "events_per_second": round(rate, 1)})
        print(f"{n} workers: {rate:.1f} events/s", flush=True)

    with open(run_dir / "results.csv", "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=["workers", "events_per_second"])
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {run_dir / 'results.csv'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
