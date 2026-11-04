# Documentation

Final report, architecture diagrams, and experiment results
(scaling, failure recovery, replica failover).

## Storage and replication

- [Storage and replication — local evidence](storage-replication.md): schema,
  sink semantics, expected-ID reconciliation, crash matrix, local PostgreSQL
  restart rehearsal, storage probe, dashboard benchmarks, and open G2/G3
  blockers.
- [Experiment runbook](../storage/experiments.md): exact reproduction commands,
  run isolation, cleanup warnings and test commands.
- Sanitized evidence: [`results/storage/`](../results/storage/).
- Dashboard operator guide: [`dashboard/README.md`](../dashboard/README.md).
