#!/usr/bin/env bash
#
# Create the events topic and print its partition layout.
#
# Usage:  ./scripts/create_topic.sh [topic] [partitions]
#
# Kafka can increase a topic's partition count but never decrease it, so the
# partition-count experiment needs one topic per variant rather than one topic
# reconfigured between runs.
set -euo pipefail

TOPIC="${1:-traffic-events}"
PARTITIONS="${2:-4}"

docker exec traffic-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic "$TOPIC" \
  --partitions "$PARTITIONS" \
  --replication-factor 1

# Printed so the partition count can be confirmed before a run starts. A topic
# auto-created by a producer gets one partition, which would silently cap the
# whole scaling experiment.
docker exec traffic-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic "$TOPIC"
