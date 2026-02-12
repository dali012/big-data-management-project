#!/usr/bin/env bash
set -euo pipefail

FLUME_AGENT_NAME="${FLUME_AGENT_NAME:-agent1}"
KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}"
KAFKA_TOPIC="${KAFKA_TOPIC:-user_events}"
HDFS_URI="${HDFS_URI:-hdfs://namenode:9000}"

# Wait for dependencies before starting the agent.
until nc -z kafka 29092; do
  echo "Waiting for Kafka at kafka:29092 ..."
  sleep 2
done

until nc -z namenode 9000; do
  echo "Waiting for NameNode at namenode:9000 ..."
  sleep 2
done

export FLUME_AGENT_NAME KAFKA_BOOTSTRAP_SERVERS KAFKA_TOPIC HDFS_URI

envsubst < /opt/flume/conf/flume-kafka-hdfs.conf.template > /opt/flume/conf/flume.conf

export FLUME_CLASSPATH="${HADOOP_HOME}/share/hadoop/common/*:${HADOOP_HOME}/share/hadoop/common/lib/*:${HADOOP_HOME}/share/hadoop/hdfs/*:${HADOOP_HOME}/share/hadoop/hdfs/lib/*:${HADOOP_HOME}/share/hadoop/mapreduce/*:${HADOOP_HOME}/share/hadoop/yarn/*"

exec /opt/flume/bin/flume-ng agent \
  --name "$FLUME_AGENT_NAME" \
  --conf /opt/flume/conf \
  --conf-file /opt/flume/conf/flume.conf \
  -Dflume.root.logger=INFO,console
