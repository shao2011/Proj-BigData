#!/bin/bash
set -euo pipefail

START_DATE="${1:-}"
END_DATE="${2:-}"
STATES="${3:-}"
SPARK_EXECUTOR_MEMORY="${SPARK_EXECUTOR_MEMORY:-2g}"
SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-2g}"
SPARK_SHUFFLE_PARTITIONS="${SPARK_SHUFFLE_PARTITIONS:-16}"
HDFS_REPLICATION="${HDFS_REPLICATION:-2}"
BATCH_EXTRA_ARGS="${BATCH_EXTRA_ARGS:-}"

EXTRA_ARGS=""
if [ -n "${START_DATE}" ]; then
  EXTRA_ARGS="${EXTRA_ARGS} --start-date ${START_DATE}"
fi
if [ -n "${END_DATE}" ]; then
  EXTRA_ARGS="${EXTRA_ARGS} --end-date ${END_DATE}"
fi
if [ -n "${STATES}" ]; then
  EXTRA_ARGS="${EXTRA_ARGS} --states ${STATES}"
fi
if [ -n "${BATCH_EXTRA_ARGS}" ]; then
  EXTRA_ARGS="${EXTRA_ARGS} ${BATCH_EXTRA_ARGS}"
fi

echo "[compose_run_batch] Running batch_layer.py on lambda-spark-master (exec=${SPARK_EXECUTOR_MEMORY}, shuffle=${SPARK_SHUFFLE_PARTITIONS})..."
docker exec lambda-spark-master /bin/bash -c \
  "mkdir -p /tmp/.ivy2 /tmp/spark-events && SPARK_SHUFFLE_PARTITIONS=${SPARK_SHUFFLE_PARTITIONS} HDFS_REPLICATION=${HDFS_REPLICATION} /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --executor-memory ${SPARK_EXECUTOR_MEMORY} \
    --driver-memory ${SPARK_DRIVER_MEMORY} \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --conf spark.executorEnv.PYTHONPATH=/workspace/project/spark_jobs \
    --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.0 \
    /workspace/project/spark_jobs/batch/batch_layer.py ${EXTRA_ARGS}"
