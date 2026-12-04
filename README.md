# Traffic Intelligence — fault-tolerant distributed processing

CO3071 Distributed Systems mini-project, HCMUT, class CC01.

Simulated CCTV cameras emit traffic detection events (accidents, overspeeding,
missing helmets…). The events flow through Kafka to a group of workers and
into a PostgreSQL event store, with a dashboard on top. The detection model is
a black box; the project is about the distributed layer: how it scales, how
it recovers when a worker dies, and whether the store survives losing its
primary.

```text
CCTV simulator ──► Kafka topic (4 partitions, key = camera_id)
                        │
                        ▼
                 worker group (1–6 workers, manual commits)
                        │
                        ▼
                 PostgreSQL (event_id primary key) ──► Streamlit dashboard
```

## Team

| Member | Role | Owns |
| --- | --- | --- |
| Anshita Varshney | Person 1 — infrastructure | `infra/` |
| Erica Bich Che | Person 2 — application layer | `app/` |
| Naman Chahar | Person 3 — storage and dashboard | `storage/`, `dashboard/` |

## Repository layout

| Path | What it is |
| --- | --- |
| `app/` | Event generator, producer, workers, scaling experiment — see `app/README.md` |
| `storage/` | Schema, Postgres sink, reconciliation, crash trials, storage probe |
| `dashboard/` | Streamlit dashboard and its benchmark |
| `infra/` | RDS Multi-AZ, Kafka on EC2, three-broker fallback |
| `results/` | Recorded experiment results used in the report |
| `docs/` | Design notes, incl. `storage-replication.md` |
| `docker-compose.yml` | Local Kafka (KRaft) and PostgreSQL 16 |
| `docker-compose.kafka-3broker.yml` | Three-broker Kafka for the replication fallback |

## Quick start (local)

Requires Docker and Python 3.11+.

```bash
docker compose up -d kafka postgres

cd app
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
./scripts/create_topic.sh traffic-events 4

WORKER_ID=worker-1 python -m worker.main     # terminal 1
WORKER_ID=worker-2 python -m worker.main     # terminal 2
python -m producer.main                      # terminal 3
```

Workers store events in memory unless `DATABASE_URL` is set, e.g.
`postgresql://postgres:traffic@localhost:5432/traffic`. The dashboard is
started as described in `dashboard/README.md`.

Tests:

```bash
cd app && pip install -r requirements-dev.txt && python -m pytest -q
```

## Experiments and results

| # | Experiment | How to run | Result |
| --- | --- | --- | --- |
| E1 | Worker scaling, 1 → 6 workers on 4 partitions | `app/README.md` | Near-linear to 3.97× at 4 workers, flat at 5–6 (`results/scaling/`) |
| E2 | Worker crash (`kill -9`), 3 commit strategies × 3 trials | `storage/experiments.md` | Recovery 13.7–16.4 s; 0 lost with post-write commits, 1 lost with at-most-once (`results/storage/`) |
| E3 | Store failover | `infra/README.md` | RDS Multi-AZ failover: pending |
| E4 | Dashboard queries, 300,000 rows | `dashboard/README.md` | Worst query p95 29.3 ms |

## Status

- **Done:** application layer, storage and reconciliation, crash trials,
  dashboard, worker scaling.
- **Pending:** RDS Multi-AZ failover (`infra/README.md`, Tier 1). Fallback if
  RDS is not available by 2 December: the three-broker Kafka cluster.
- **Known limitation:** a worker exits if PostgreSQL stays down past one
  reconnect. Under at-least-once nothing is lost — a restarted worker resumes
  from the last committed offset — but recovery needs a restart.
- **Out of scope by decision:** Terraform, CloudWatch and Spot instances (see
  `infra/README.md`).

Never commit `.env`, passwords, `*.pem` or Terraform state. `.gitignore`
covers them; check `git status` before committing.
