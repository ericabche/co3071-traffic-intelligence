#!/usr/bin/env bash
#
# Kill the leader of one partition on the three-broker cluster and measure
# how long until another in-sync replica is leader.
#
# Usage (from repo root, cluster from docker-compose.kafka-3broker.yml up):
#   infra/scripts/broker_failover.sh [topic] [partition]
#
# Run the producer at the same time with METRICS_PATH set: its
# delivery_failed counter shows whether any write was refused, and its
# delivered total can be compared with the topic's end offsets afterwards.
#
# Resolution is about half a second (one docker exec per check).
set -euo pipefail

TOPIC="${1:-traffic-events-rf3}"
PARTITION="${2:-0}"

now() { python3 -c 'import time; print(f"{time.time():.3f}")'; }

describe() { # $1 = broker id to ask
  docker exec "traffic-kafka-$1" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "kafka-$1:29092" --describe --topic "$TOPIC" 2>/dev/null
}

leader_of() { # $1 = broker id to ask; prints the leader id, or "none"
  describe "$1" | awk -v p="$PARTITION" '
    $0 ~ "Partition: "p"[[:space:]]" {
      for (i = 1; i <= NF; i++) if ($i == "Leader:") { print $(i+1); exit }
    }'
}

OLD=$(leader_of 1)
[ -n "$OLD" ] && [ "$OLD" != "none" ] || { echo "No leader for $TOPIC/$PARTITION"; exit 1; }
SURVIVOR=$([ "$OLD" = "1" ] && echo 2 || echo 1)

echo "Before:"; describe "$SURVIVOR"
echo
echo "Killing broker $OLD (leader of partition $PARTITION)"
T0=$(now)
docker kill "traffic-kafka-$OLD" >/dev/null

while true; do
  NEW=$(leader_of "$SURVIVOR" || true)
  if [ -n "$NEW" ] && [ "$NEW" != "none" ] && [ "$NEW" != "$OLD" ]; then
    break
  fi
  sleep 0.2
done
T1=$(now)

echo "New leader: broker $NEW"
python3 -c "print(f'leader_election_seconds={$T1 - $T0:.3f}')"
echo
echo "After:"; describe "$SURVIVOR"
echo
echo "Restore with: docker start traffic-kafka-$OLD"
