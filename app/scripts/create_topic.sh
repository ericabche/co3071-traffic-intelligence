#!/usr/bin/env bash
#
# Create the events topic and print its partition layout.
#
# Usage:  ./scripts/create_topic.sh [topic] [partitions] [replication-factor]
#
# Kafka can increase a topic's partition count but never decrease it, so the
# partition-count experiment needs one topic per variant rather than one topic
# reconfigured between runs.
#
# Replication factor 1 is the single-broker default. For the three-broker
# fallback (docker-compose.kafka-3broker.yml) use 3, with
# KAFKA_CONTAINER=traffic-kafka-1 KAFKA_BOOTSTRAP=kafka-1:29092 (inside the
# container only the internal listener reaches all three brokers).
set -euo pipefail

TOPIC="${1:-traffic-events}"
PARTITIONS="${2:-4}"
RF="${3:-1}"
CONTAINER="${KAFKA_CONTAINER:-traffic-kafka}"
BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"

EXTRA=()
# With three copies, require two to acknowledge an acks=all write. One broker
# can then die without refusing writes; two cannot.
if [ "$RF" -ge 3 ]; then
  EXTRA=(--config min.insync.replicas=2)
fi

docker exec "$CONTAINER" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists \
  --topic "$TOPIC" \
  --partitions "$PARTITIONS" \
  --replication-factor "$RF" ${EXTRA[@]+"${EXTRA[@]}"}
# (That expansion form keeps macOS's bash 3.2 happy with an empty array.)

# Printed so the partition count can be confirmed before a run starts. A topic
# auto-created by a producer gets one partition, which would silently cap the
# whole scaling experiment.
docker exec "$CONTAINER" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" --describe --topic "$TOPIC"
