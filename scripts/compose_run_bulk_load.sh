#!/bin/bash
set -euo pipefail

INPUT_CSV="${1:-/workspace/project/data/sample/2022-09-06.csv}"
MODE="${2:-append}"
SPARK_EXECUTOR_MEMORY="${SPARK_EXECUTOR_MEMORY:-2g}"
SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-2g}"
SPARK_SHUFFLE_PARTITIONS="${SPARK_SHUFFLE_PARTITIONS:-24}"
HDFS_REPLICATION="${HDFS_REPLICATION:-2}"

echo "[compose_run_bulk_load] Loading ${INPUT_CSV} into HDFS Bronze Parquet (mode=${MODE})..."
docker exec lambda-spark-master /bin/bash -c \
  "mkdir -p /tmp/.ivy2 /tmp/spark-events && SPARK_SHUFFLE_PARTITIONS=${SPARK_SHUFFLE_PARTITIONS} HDFS_REPLICATION=${HDFS_REPLICATION} /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --executor-memory ${SPARK_EXECUTOR_MEMORY} \
    --driver-memory ${SPARK_DRIVER_MEMORY} \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --conf spark.executorEnv.PYTHONPATH=/workspace/project/spark_jobs \
    /workspace/project/spark_jobs/ingestion/csv_bulk_to_hdfs.py \
    --input-csv file://${INPUT_CSV} --mode ${MODE}"
