#!/usr/bin/env bash
set -euo pipefail

/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.sql.shuffle.partitions=8 \
  /opt/spark/jobs/batch_recommender.py
