#!/usr/bin/env bash
# Create the topic. Kafka can INCREASE a topic's partition count but never
# decrease it, so the partition-count experiment needs one topic per variant.
set -euo pipefail

TOPIC="${1:-traffic-events}"
PARTITIONS="${2:-4}"

docker exec traffic-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic "$TOPIC" \
  --partitions "$PARTITIONS" \
  --replication-factor 1

docker exec traffic-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic "$TOPIC"
