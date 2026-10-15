#!/usr/bin/env bash
# Live view of which worker owns which partition, and how far behind they are.
# Run this in a third terminal while you kill workers.
#
# Reading the output:
#   PARTITION       which partitions exist on the topic
#   CONSUMER-ID     which worker currently owns each one -- this is the column
#                   that changes during a rebalance
#   CURRENT-OFFSET  how far that partition has been committed
#   LOG-END-OFFSET  how far the producer has written
#   LAG             the difference: how many events are waiting. Rising lag
#                   means the workers cannot keep up with the producer, which
#                   is what you want to see before adding workers.
#
# A partition with no CONSUMER-ID is unassigned -- normal for the second or two
# during a rebalance, a problem if it stays that way.

# -e exit on error, -u error on undefined variable, -o pipefail catch failures
# anywhere in a pipeline rather than only at its end.
set -euo pipefail

# Defaults to the group in config.py; pass another as the first argument.
GROUP="${1:-traffic-workers}"

while true; do
  clear
  docker exec traffic-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 \
    --describe --group "$GROUP" || true
  # The `|| true` keeps the loop alive when the command fails, which it does
  # whenever no workers are running -- without it, `set -e` would kill this
  # script at exactly the moment you killed the last worker.

  # Two seconds is short enough to watch a rebalance happen, long enough not to
  # hammer the broker with describe calls.
  sleep 2
done