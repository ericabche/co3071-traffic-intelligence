# `results/storage/` — sanitized experiment evidence

These files are generated from the local experiments in
`storage/experiments.md`. Raw JSONL, logs and full per-trial analysis stay
under ignored `runs/<run-id>/`; nothing here contains a password or AWS
credential, and the recorded summaries use endpoint labels rather than DSNs.

| File | Source |
| --- | --- |
| `run_manifest.json` | `storage/scripts/collect_results.py`; trial settings, expected/missing counts, producer rates, commit/environment metadata. |
| `crash_trials.csv` | Same collector; one row per crash/restart trial for tables. |
| `postgres_restart_rehearsal.json` | Same collector; local restart trials only. |
| `probe_local_rehearsal.json` | Summarized raw probe JSONL from `storage/scripts/probe_storage.py`. |
| `deterministic_replay.json` | One repeat-write run through two `PostgresSink` instances. |
| `dashboard_benchmark.json` / `.csv` | `storage/scripts/benchmark_dashboard.py` on the 300k-row disposable fixture. |

The current recorded runs are local PostgreSQL 16.13 / Docker Compose evidence.
They are **not** AWS/RDS failover results. AWS-dependent P3-06 work remains
blocked on G2, and sustained-worker recovery remains blocked on G3.

Regenerate the trial summary:

```bash
PYTHONPATH=app:. python -m storage.scripts.collect_results \
  --result-glob 'runs/p3-*/result.json' --output-dir results/storage \
  --postgres-version 16.13 \
  --database-topology 'local Docker Compose PostgreSQL 16.13 single primary; no replica'
```

Regenerate the benchmark on a fresh disposable database:

```bash
PYTHONPATH=app:. python -m storage.scripts.benchmark_dashboard \
  --database-url "$PERF_DATABASE_URL" \
  --rows 300000 --repetitions 20 --load-fixture \
  --output results/storage/dashboard_benchmark.json \
  --csv results/storage/dashboard_benchmark.csv
```
