#!/usr/bin/env bash
set -euo pipefail

echo "== Raw (Flume) =="
docker compose exec namenode hdfs dfs -ls -R /data/raw/events | tail -n 20 || true

echo "== Curated (Spark streaming) =="
docker compose exec namenode hdfs dfs -ls -R /data/curated/events | tail -n 20 || true

echo "== Collaborative Filtering Recommendations =="
docker compose exec namenode hdfs dfs -ls -R /data/recommendations/cf | tail -n 20 || true

echo "== Graph Recommendations =="
docker compose exec namenode hdfs dfs -ls -R /data/recommendations/graph | tail -n 20 || true
