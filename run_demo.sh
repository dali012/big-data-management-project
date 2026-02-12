#!/usr/bin/env bash
set -euo pipefail

# One-command demo runner for the Real-Time Intelligent Recommendation Pipeline.
# Env overrides (optional):
#   BUILD_IMAGES=true|false (default: true)
#   STREAMING_WARMUP_SECONDS=<int> (default: 90)
#   AUTO_OPEN_URLS=true|false (default: false)

BUILD_IMAGES="${BUILD_IMAGES:-true}"
STREAMING_WARMUP_SECONDS="${STREAMING_WARMUP_SECONDS:-90}"
AUTO_OPEN_URLS="${AUTO_OPEN_URLS:-false}"

COMPOSE_CMD="docker compose"

print_step() {
  printf "\n[%s] %s\n" "$(date +"%H:%M:%S")" "$1"
}

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "Missing required command: $1"
    exit 1
  fi
}

wait_for_running_service() {
  local service="$1"
  local timeout_seconds="$2"
  local start_ts current status

  start_ts=$(date +%s)
  while true; do
    status="$($COMPOSE_CMD ps --status running --services 2>/dev/null || true)"
    if echo "$status" | grep -q "^${service}$"; then
      return 0
    fi

    current=$(date +%s)
    if (( current - start_ts > timeout_seconds )); then
      echo "Timed out waiting for service '${service}' to be running."
      $COMPOSE_CMD ps
      exit 1
    fi
    sleep 2
  done
}

wait_for_http() {
  local url="$1"
  local timeout_seconds="$2"
  local start_ts current

  start_ts=$(date +%s)
  while true; do
    if curl -fsS "$url" >/dev/null 2>&1; then
      return 0
    fi

    current=$(date +%s)
    if (( current - start_ts > timeout_seconds )); then
      echo "Timed out waiting for HTTP endpoint: $url"
      exit 1
    fi
    sleep 2
  done
}

ensure_streaming_job_started() {
  print_step "Starting Spark streaming ETL in background"

  # Stop any previous ETL process to keep reruns deterministic.
  $COMPOSE_CMD exec -T spark-master bash -lc \
    "pids=\$(ps -eo pid,args | awk '/[s]treaming_etl.py/ {print \$1}'); \
     if [ -n \"\$pids\" ]; then kill \$pids || true; fi"

  $COMPOSE_CMD exec -T spark-master bash -lc \
    "nohup bash /opt/spark/submit_streaming.sh >/tmp/streaming-etl.log 2>&1 &"

  sleep 5

  if ! $COMPOSE_CMD exec -T spark-master bash -lc "pgrep -f '/opt/spark/jobs/streaming_etl.py' >/dev/null"; then
    echo "Streaming ETL failed to start. Recent log:"
    $COMPOSE_CMD exec -T spark-master bash -lc "tail -n 120 /tmp/streaming-etl.log || true"
    exit 1
  fi

  echo "Streaming ETL started. Logs: docker compose exec spark-master tail -f /tmp/streaming-etl.log"
}

stop_streaming_job() {
  print_step "Stopping Spark streaming ETL before batch"
  $COMPOSE_CMD exec -T spark-master bash -lc \
    "pids=\$(ps -eo pid,args | awk '/[s]treaming_etl.py/ {print \$1}'); \
     if [ -n \"\$pids\" ]; then kill \$pids || true; fi"
  sleep 3
}

open_urls_if_requested() {
  if [[ "$AUTO_OPEN_URLS" != "true" ]]; then
    return 0
  fi

  if command -v xdg-open >/dev/null 2>&1; then
    xdg-open http://localhost:5050 >/dev/null 2>&1 || true
    xdg-open http://localhost:9870 >/dev/null 2>&1 || true
    xdg-open http://localhost:8080 >/dev/null 2>&1 || true
    xdg-open http://localhost:8081 >/dev/null 2>&1 || true
    xdg-open http://localhost:5000/health >/dev/null 2>&1 || true
  fi
}

main() {
  require_cmd docker
  require_cmd curl

  print_step "Booting infrastructure"
  if [[ "$BUILD_IMAGES" == "true" ]]; then
    $COMPOSE_CMD up -d --build
  else
    $COMPOSE_CMD up -d
  fi

  print_step "Waiting for core services"
  wait_for_running_service zookeeper 180
  wait_for_running_service kafka 180
  wait_for_running_service namenode 240
  wait_for_running_service datanode 240
  wait_for_running_service spark-master 180
  wait_for_running_service spark-worker 180
  wait_for_running_service flume 180
  wait_for_running_service synthetic-web 180
  wait_for_running_service dashboard 180

  wait_for_http "http://localhost:5000/health" 120
  wait_for_http "http://localhost:5050/api/health" 120

  print_step "Creating Kafka topic"
  bash scripts/create_kafka_topic.sh

  print_step "Initializing HDFS folders"
  if ! bash scripts/init_hdfs.sh >/tmp/run_demo_init_hdfs.log 2>&1; then
    echo "HDFS initialization failed. Dumping /tmp/run_demo_init_hdfs.log"
    cat /tmp/run_demo_init_hdfs.log
    exit 1
  fi
  echo "HDFS paths initialized. Full log: /tmp/run_demo_init_hdfs.log"

  ensure_streaming_job_started

  print_step "Collecting streaming data for ${STREAMING_WARMUP_SECONDS}s"
  sleep "$STREAMING_WARMUP_SECONDS"

  stop_streaming_job

  print_step "Running batch recommendation job"
  $COMPOSE_CMD exec -T spark-master bash /opt/spark/submit_batch.sh

  print_step "Inspecting outputs"
  bash scripts/inspect_outputs.sh

  print_step "Live stack status"
  $COMPOSE_CMD ps

  print_step "Demo completed"
  cat <<MSG
- HDFS UI: http://localhost:9870
- Spark Master UI: http://localhost:8080
- Spark Worker UI: http://localhost:8081
- Synthetic Web API: http://localhost:5000
- Dashboard: http://localhost:5050
- Streaming log: docker compose exec spark-master tail -f /tmp/streaming-etl.log

Pipeline outputs verified at:
- /data/raw/events
- /data/curated/events
- /data/recommendations/cf
- /data/recommendations/graph
MSG

  open_urls_if_requested
}

main "$@"
