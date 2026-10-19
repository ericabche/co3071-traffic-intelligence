#!/usr/bin/env bash
#
# Live view of which worker owns which partition, and how far behind each one
# is. Keep this open in its own terminal while killing a worker.
#
# Reading the output:
#   PARTITION       the partitions on the topic
#   CONSUMER-ID     which worker currently owns each one. This is the column
#                   that changes during a rebalance.
#   CURRENT-OFFSET  how far that partition has been committed
#   LOG-END-OFFSET  how far the producer has written
#   LAG             the difference, i.e. how many events are waiting. Rising
#                   lag means the workers cannot keep up with the producer,
#                   which is the state a scaling experiment needs.
#
# A partition with no CONSUMER-ID is unassigned: normal for a second or two
# during a rebalance, a problem if it stays that way.

# -e exit on error, -u error on an undefined variable, -o pipefail catch a
# failure anywhere in a pipeline rather than only at its end.
set -euo pipefail

# Defaults to the group in config.py; pass another as the first argument.
GROUP="${1:-traffic-workers}"

while true; do
  clear
  docker exec traffic-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 \
    --describe --group "$GROUP" || true
  # The `|| true` keeps the loop alive when the command fails, which it does
  # whenever no workers are running. Without it, `set -e` would kill this
  # script at the moment the last worker was killed.

  # Short enough to watch a rebalance happen, long enough not to flood the
  # broker with describe calls.
  sleep 2
done
