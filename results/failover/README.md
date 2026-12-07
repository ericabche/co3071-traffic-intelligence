# E3 — three-broker replication failover

Local fallback for the RDS Multi-AZ experiment, which was not reached. Three
Kafka brokers, replication factor 3, min.insync.replicas=2, every node both a
broker and a KRaft controller (docker-compose.kafka-3broker.yml). A producer
writes 200 events/s to a four-partition topic while the leader of one partition
is removed with `docker kill`, which gives it no chance to leave cleanly.

Measured 7 December 2026 on Erica's MacBook Pro, Kafka in Docker Desktop.

| Trial | Broker killed | Partition watched | Active controller | Cluster state | Leader election |
|---|---|---|---|---|---|
| 1 | 1 | 0 | unknown | started < 1 min earlier | 23.404 s |
| 2 | 3 | 2 | no | warm | 10.131 s |
| 3 | 2 | 1 | **yes** | warm | 12.883 s |

Producer metrics per trial are in `trial1-producer.jsonl`, `trial2-` and
`trial3-`. Leader election times are from the stdout of
`infra/scripts/broker_failover.sh`, which was not captured to a file.

## What the numbers mean

**Trial 2 is the baseline.** 10.131 s is broker.session.timeout.ms (9 s) plus
the resolution of the measurement: the script re-describes the topic through a
new JVM on every poll, at 1.23 s per call. The election itself costs nothing;
the controller must first wait out the dead broker's missed heartbeats before it
can fence it. Same structure as the worker recovery in E2, one layer down.

**Trial 3 killed the active controller**, confirmed before the kill and again
after, when the metadata quorum's LeaderEpoch had moved from 4 to 6 and the
metadata log's leadership had passed to broker 1. Cost: 2.75 s more than an
ordinary broker, roughly one Raft election round at the default timeouts.

**Trial 1 is an outlier**, kept because it is informative. The cluster was under
a minute old and the producer was still retrying to acquire its idempotence PID
because the transaction coordinator had not finished loading. The same effect
appears independently in E1 (see results/scaling/README.md). Measure on a warm
cluster.

## Durability

No acknowledged write was lost in any trial. No delivery_failed was recorded.
Produced and delivered counters agreed to within two events per run, which is
the delivery callback for the last records falling into the next sampling
window. Topic end offsets totalled 60,959 records across the three trials,
consistent with a sustained 199-200 events/s over the combined run time.

This is a counter-level result, not a reconciliation: unlike E2, these trials
did not capture expected event ids with an independent consumer. They establish
that no acknowledged write was refused, not that every generated event reached
the log.

Each failure also left the surviving replicas at exactly min.insync.replicas=2,
so one further concurrent loss would have refused writes rather than accept
records a later leader might not hold.

## Reproducing

    docker compose stop kafka
    docker compose -f docker-compose.kafka-3broker.yml up -d
    docker exec traffic-kafka-1 /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-1:29092 --create --topic traffic-events-rf3 \
      --partitions 4 --replication-factor 3 --config min.insync.replicas=2

Wait until --describe shows three ids in Isr on every partition, and give a
freshly started cluster a minute before measuring.

    cd app
    BOOTSTRAP_SERVERS=localhost:9092,localhost:9094,localhost:9096 \
    TOPIC=traffic-events-rf3 EVENTS_PER_SECOND=200 \
    METRICS_PATH=runs/rf3-producer.jsonl python -m producer.main &

    cd ..
    bash infra/scripts/broker_failover.sh traffic-events-rf3 0
    docker start traffic-kafka-<the one that was killed>

Which node is the active controller:

    docker exec traffic-kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh \
      --bootstrap-server kafka-1:29092 describe --status
