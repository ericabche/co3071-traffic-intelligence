#!/usr/bin/env bash
# Start or stop the full demo stack for the recorded presentation.
# Uses its own topic and a fresh consumer group every run, so no earlier
# experiment can leave committed offsets or stored rows behind.
#
#   ./demo.sh up     bring everything up and wait until it is warm
#   ./demo.sh kill   kill worker-2 the way a crash would (this is the demo)
#   ./demo.sh down   stop the Python processes, leave the containers running
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export DATABASE_URL="${DATABASE_URL:-postgresql://postgres:traffic@localhost:5432/traffic_demo}"
RUN="$ROOT/app/runs/demo"
TOPIC=traffic-demo
KT="docker exec traffic-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"

case "${1:-up}" in

up)
  # Any worker or producer left over from an earlier run stays in the consumer
  # group and starves the new ones of partitions.
  if pgrep -f "worker.main|producer.main" >/dev/null; then
    echo "Killing leftover worker/producer processes"
    pkill -f "worker.main" || true
    pkill -f "producer.main" || true
    sleep 2
  fi
  # A stale Streamlit keeps port 8501 and its own DATABASE_URL, so the new one
  # silently fails to bind and the curl check passes against the old page.
  pkill -f "streamlit run dashboard/app.py" 2>/dev/null || true

  # The three-broker failover cluster holds port 9092 if it is still up.
  docker compose -f "$ROOT/docker-compose.kafka-3broker.yml" stop 2>/dev/null || true
  docker compose -f "$ROOT/docker-compose.yml" up -d kafka postgres

  printf 'Waiting for Postgres'
  until docker exec traffic-postgres pg_isready -U postgres >/dev/null 2>&1; do
    printf '.'; sleep 1
  done; echo

  # The demo writes to its own database and starts from an empty table. Event
  # ids and (camera_id, sequence) repeat between runs, so reusing `traffic`
  # makes every write a suppressed duplicate — correct, but invisible on film.
  # It also keeps the 300k benchmark rows in `traffic` untouched.
  if ! docker exec traffic-postgres psql -U postgres -lqt | cut -d'|' -f1 | grep -qw traffic_demo; then
    echo "Creating database traffic_demo"
    docker exec traffic-postgres psql -U postgres -c "CREATE DATABASE traffic_demo" >/dev/null
  fi
  if ! docker exec traffic-postgres psql -U postgres -d traffic_demo -c '\dt events' 2>/dev/null | grep -q events; then
    echo "Applying storage/schema.sql to traffic_demo"
    docker exec -i traffic-postgres psql -U postgres -d traffic_demo < "$ROOT/storage/schema.sql"
  fi
  docker exec traffic-postgres psql -U postgres -d traffic_demo -c "TRUNCATE events" >/dev/null

  printf 'Waiting for Kafka'
  until $KT --list >/dev/null 2>&1; do printf '.'; sleep 2; done; echo

  # A fresh topic each run: no replay of events already in the database, so the
  # dashboard shows real rows arriving instead of suppressed duplicates.
  $KT --delete --topic "$TOPIC" 2>/dev/null || true
  sleep 5
  $KT --create --topic "$TOPIC" --partitions 4 --replication-factor 1
  GROUP="demo-$(date +%s)"
  echo "Topic $TOPIC (4 partitions), consumer group $GROUP"

  # A Kafka container that answers is not a Kafka that is ready: the group
  # coordinator is still loading. This pause is the lesson from E1 and E3 trial 1.
  echo "Letting the broker warm up (30 s)"; sleep 30

  mkdir -p "$RUN"
  rm -f "$RUN"/worker-*.jsonl "$RUN"/producer.jsonl "$RUN"/*.log

  cd "$ROOT/app"
  export TOPIC
  export CONSUMER_GROUP="$GROUP"
  WORKER_ID=worker-1 METRICS_PATH=runs/demo/worker-1.jsonl \
    python -m worker.main >"$RUN/worker-1.log" 2>&1 & echo $! > /tmp/w1.pid
  WORKER_ID=worker-2 METRICS_PATH=runs/demo/worker-2.jsonl \
    python -m worker.main >"$RUN/worker-2.log" 2>&1 & echo $! > /tmp/w2.pid
  EVENTS_PER_SECOND=50 METRICS_PATH=runs/demo/producer.jsonl \
    python -m producer.main >"$RUN/producer.log" 2>&1 & echo $! > /tmp/prod.pid

  cd "$ROOT"
  METRICS_GLOB="$ROOT/app/runs/demo/worker-*.jsonl" \
  METRICS_INTERVAL_SECONDS=2 DASHBOARD_REFRESH_SECONDS=2 \
  PYTHONPATH=app:. python -m streamlit run dashboard/app.py \
    --server.address 127.0.0.1 --server.headless true \
    >"$RUN/dashboard.log" 2>&1 & echo $! > /tmp/dash.pid

  printf 'Waiting for the dashboard'
  until curl -sf http://127.0.0.1:8501 >/dev/null 2>&1; do printf '.'; sleep 1; done; echo

  echo
  echo "  Dashboard:  http://127.0.0.1:8501"
  echo "  Wait until both workers are active with partitions 0,1 and 2,3,"
  echo "  and Suppressed / processed reads 0.0%. Then, on camera:"
  echo "      ./demo.sh kill"
  echo "  Afterwards:  ./demo.sh down"
  ;;

kill)
  echo "Killing worker-2 (kill -9, no clean shutdown)"
  kill -9 "$(cat /tmp/w2.pid)" 2>/dev/null || true
  echo "Now wait about 20 s without touching anything."
  echo "worker-2 goes stale after ~6 s; worker-1 takes 0,1,2,3 after ~13 s."
  ;;

down)
  for f in /tmp/w1.pid /tmp/w2.pid /tmp/prod.pid /tmp/dash.pid; do
    [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null || true
    rm -f "$f"
  done
  pkill -f "worker.main" 2>/dev/null || true
  pkill -f "producer.main" 2>/dev/null || true
  pkill -f "streamlit run dashboard/app.py" 2>/dev/null || true
  echo "Stopped. Containers still running; stop them with: docker compose stop"
  ;;

*) echo "usage: ./demo.sh [up|kill|down]" >&2; exit 1 ;;
esac
