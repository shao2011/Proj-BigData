#!/bin/bash
set -euo pipefail

echo "[compose_run_streaming] Launching Bronze Archiver (kafka_to_hdfs.py) in background..."
docker exec -d lambda-spark-master /bin/bash -c \
  "mkdir -p /tmp/.ivy2-bronze /tmp/spark-events && /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.cores.max=2 \
    --conf spark.executor.cores=1 \
    --conf spark.executor.memory=1g \
    --conf spark.jars.ivy=/tmp/.ivy2-bronze \
    --conf spark.executorEnv.PYTHONPATH=/workspace/project/spark_jobs \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
    /workspace/project/spark_jobs/ingestion/kafka_to_hdfs.py \
    > /tmp/kafka_to_hdfs.log 2>&1"

echo "[compose_run_streaming] Launching Speed Layer (speed_layer.py) in background..."
docker exec -d lambda-spark-master /bin/bash -c \
  "mkdir -p /tmp/.ivy2-speed /tmp/spark-events && /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.cores.max=2 \
    --conf spark.executor.cores=1 \
    --conf spark.executor.memory=1g \
    --conf spark.jars.ivy=/tmp/.ivy2-speed \
    --conf spark.executorEnv.PYTHONPATH=/workspace/project/spark_jobs \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,com.datastax.spark:spark-cassandra-connector_2.12:3.5.0 \
    /workspace/project/spark_jobs/streaming/speed_layer.py \
    > /tmp/speed_layer.log 2>&1"

echo "[compose_run_streaming] Streaming jobs started. Inspect logs with:"
echo "  docker exec lambda-spark-master tail -f /tmp/kafka_to_hdfs.log"
echo "  docker exec lambda-spark-master tail -f /tmp/speed_layer.log"
