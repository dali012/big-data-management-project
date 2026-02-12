#!/usr/bin/env bash
set -euo pipefail

mkdir -p /tmp/.ivy

/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  --conf spark.jars.ivy=/tmp/.ivy \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.streaming.stopGracefullyOnShutdown=true \
  /opt/spark/jobs/streaming_etl.py
