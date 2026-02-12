#!/usr/bin/env bash
set -euo pipefail

for path in \
  /data/raw/events \
  /data/curated/events \
  /data/analytics/realtime_event_counts \
  /data/recommendations/cf \
  /data/recommendations/graph \
  /checkpoints/streaming/curated_events \
  /checkpoints/streaming/realtime_event_counts

do
  docker compose exec namenode hdfs dfs -mkdir -p "$path"
done

docker compose exec namenode hdfs dfs -ls -R /data
