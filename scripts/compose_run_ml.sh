#!/bin/bash
set -euo pipefail

NUM_TREES="${1:-50}"
MAX_DEPTH="${2:-6}"
SPARK_EXECUTOR_MEMORY="${SPARK_EXECUTOR_MEMORY:-2g}"
SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-2g}"
SPARK_SHUFFLE_PARTITIONS="${SPARK_SHUFFLE_PARTITIONS:-16}"
HDFS_REPLICATION="${HDFS_REPLICATION:-2}"
ML_ALGORITHM="${ML_ALGORITHM:-gbt}"
ML_USE_CLASS_WEIGHTS="${ML_USE_CLASS_WEIGHTS:-1}"
ML_TRAIN_EXTRA_ARGS="${ML_TRAIN_EXTRA_ARGS:-}"

WEIGHT_FLAG=""
if [ "${ML_USE_CLASS_WEIGHTS}" = "1" ]; then
  WEIGHT_FLAG="--use-class-weights"
fi

echo "[compose_run_ml] Training severity model (algo=${ML_ALGORITHM}, trees/iter=${NUM_TREES}, depth=${MAX_DEPTH}, class_weights=${ML_USE_CLASS_WEIGHTS}, exec=${SPARK_EXECUTOR_MEMORY}, shuffle=${SPARK_SHUFFLE_PARTITIONS})..."
docker exec lambda-spark-master /bin/bash -c \
  "mkdir -p /tmp/.ivy2 /tmp/spark-events && SPARK_SHUFFLE_PARTITIONS=${SPARK_SHUFFLE_PARTITIONS} HDFS_REPLICATION=${HDFS_REPLICATION} PYTHONPATH=/workspace/project/spark_jobs:/workspace/project/.spark_pydeps /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --executor-memory ${SPARK_EXECUTOR_MEMORY} \
    --driver-memory ${SPARK_DRIVER_MEMORY} \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --conf spark.executorEnv.PYTHONPATH=/workspace/project/spark_jobs:/workspace/project/.spark_pydeps \
    --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.0 \
    /workspace/project/spark_jobs/ml/train_severity_model.py \
    --algorithm ${ML_ALGORITHM} --num-trees ${NUM_TREES} --max-iter ${NUM_TREES} --max-depth ${MAX_DEPTH} ${WEIGHT_FLAG} ${ML_TRAIN_EXTRA_ARGS}"

echo "[compose_run_ml] ML training completed."
