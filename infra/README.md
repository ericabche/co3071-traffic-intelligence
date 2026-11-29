# Infrastructure — Person 1

The full plan (Terraform for VPC, EC2, Spot, RDS, plus CloudWatch) was cut to
what the experiments actually need. Everything here is created by hand; what
was dropped, and why, is listed at the end and goes in the report.

Never commit `.env`, `*.pem`, `*.tfstate` or anything with a password in it.
Run `git status` before every commit that touches this folder.

## 0. Before creating anything

- Set an AWS Budget with an email alert (Billing → Budgets).
- Check the current price of the instance class. Multi-AZ runs two instances
  and is usually outside the free tier.
- Agree in writing who owns the account and who holds the password.

## Tier 1 — one RDS PostgreSQL instance, Multi-AZ

The one part that cannot be dropped: without it there is no replication or
failover result. Console or CLI, either counts.

```bash
aws rds create-db-instance \
  --db-instance-identifier traffic-db \
  --engine postgres --engine-version 16 \
  --db-instance-class db.t4g.micro \
  --allocated-storage 20 \
  --multi-az \
  --db-name traffic \
  --master-username traffic_admin \
  --master-user-password "$RDS_PASSWORD" \
  --publicly-accessible \
  --vpc-security-group-ids "$SG_ID"      # 5432 open to the team's IPs only

aws rds wait db-instance-available --db-instance-identifier traffic-db
aws rds describe-db-instances --db-instance-identifier traffic-db \
  --query 'DBInstances[0].[Endpoint.Address,Endpoint.Port,MultiAZ,AvailabilityZone,SecondaryAvailabilityZone]'
```

**Why Multi-AZ and not a read replica.** Multi-AZ keeps a synchronous standby
in a second availability zone that is promoted automatically, but cannot be
read from. A read replica is a readable, asynchronously replicated copy with
no automatic promotion. The experiment is a failover test, so Multi-AZ.

### Hand-over to Naman

| Item | Value |
| --- | --- |
| Writer endpoint and port | from `describe-db-instances` above |
| Database / user / password | `traffic` / `traffic_admin` / shared privately, never in Git |
| TLS | PostgreSQL 16 on RDS requires TLS. CA bundle: `https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem` |
| Failover permission | Explicit, written: he may run the reboot-with-failover below |

DSN format (keep it in `.env`, which Git ignores):

```text
DATABASE_URL=postgresql://traffic_admin:<password>@<endpoint>:5432/traffic?sslmode=verify-full&sslrootcert=global-bundle.pem
```

### Verify, then measure failover

```bash
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f storage/schema.sql

PYTHONPATH=app:. python -m storage.scripts.probe_storage \
  --database-url "$DATABASE_URL" --run-id rds-failover-1 \
  --interval-seconds 0.5 --duration-seconds 300 \
  --action-after-seconds 10 --action-label rds_reboot_failover \
  --action-command "aws rds reboot-db-instance --db-instance-identifier traffic-db --force-failover"
```

The probe records how long writes were refused and whether any acknowledged
write was lost. `describe-db-instances` before and after should show the
primary and secondary availability zones swapped.

**CAP framing:** during promotion the endpoint refuses writes — the system
chooses consistency over availability for that window, and the window is the
number the test measures.

## Tier 2 — Kafka broker on EC2 (only after Tier 1 is handed over)

One small EC2 instance with Docker, security group allowing 9092 from the
team's IPs. Copy `infra/kafka-ec2/docker-compose.yml` to it, then:

```bash
PUBLIC_HOST=<instance public DNS> docker compose up -d
```

`KAFKA_ADVERTISED_LISTENERS` uses `PUBLIC_HOST`; with `localhost` there the
broker accepts connections but never delivers. The application needs one
change: `BOOTSTRAP_SERVERS=<PUBLIC_HOST>:9092`. Workers can then run from
several laptops at once (e.g. three laptops × two workers).

## Fallback — three local brokers (if no RDS by Wed 2 Dec)

Genuine replication and leader-election evidence without AWS:

```bash
docker compose stop kafka
docker compose -f docker-compose.kafka-3broker.yml up -d
KAFKA_CONTAINER=traffic-kafka-1 KAFKA_BOOTSTRAP=kafka-1:29092 \
  app/scripts/create_topic.sh traffic-events-rf3 4 3

# terminal 1: producer writing with acks=all
mkdir -p runs && cd app && BOOTSTRAP_SERVERS=localhost:9092,localhost:9094,localhost:9096 \
  TOPIC=traffic-events-rf3 METRICS_PATH=../runs/rf3-producer.jsonl \
  METRICS_INTERVAL_SECONDS=0.5 python -m producer.main

# terminal 2: kill the leader of partition 0
infra/scripts/broker_failover.sh traffic-events-rf3 0
```

Report `leader_election_seconds`, whether `delivery_failed` rose in the
producer metrics, and that the delivered count matches the topic's end
offsets (`kafka-get-offsets.sh --topic traffic-events-rf3`). With
replication factor 3 and `min.insync.replicas=2`, one broker can die without
refusing writes; a second one cannot.

## Cleanup

Stop the RDS instance whenever nobody is running an experiment. After
submission: final snapshot, then delete the instance, EC2 and security groups.

```bash
aws rds delete-db-instance --db-instance-identifier traffic-db \
  --final-db-snapshot-identifier traffic-db-final
```

## Dropped on purpose (state these in the report)

| Dropped | Report wording |
| --- | --- |
| Terraform | Infrastructure was provisioned manually; codifying it as Terraform was out of scope for the time available. |
| CloudWatch | Monitoring used the application's own metrics stream, which every experiment already reads. |
| Spot instances | Worker failure was induced with `kill -9` rather than Spot reclamation; the recovery path exercised is identical. The intent was an externally triggered failure, and that was not reached. |
