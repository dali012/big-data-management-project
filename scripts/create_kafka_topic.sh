#!/usr/bin/env bash
set -euo pipefail

docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --create \
  --if-not-exists \
  --topic user_events \
  --replication-factor 1 \
  --partitions 3

docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --describe \
  --topic user_events
