#!/bin/bash
set -euo pipefail

NS="${K8S_NAMESPACE:-bigdata-lambda}"

SPARK_MASTER_POD="$(kubectl get pods -n "${NS}" -l app=spark-master -o jsonpath='{.items[0].metadata.name}')"
WORKER_POD="$(kubectl get pods -n "${NS}" -l app=spark-worker -o jsonpath='{.items[0].metadata.name}')"

echo "[test_spark_failover] Launching batch_layer.py in background on Spark cluster..."
kubectl exec -n "${NS}" "${SPARK_MASTER_POD}" -- /bin/bash -c \
  "mkdir -p /tmp/.ivy2 && /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --conf spark.executorEnv.PYTHONPATH=/workspace/project/spark_jobs \
    --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.0 \
    /workspace/project/spark_jobs/batch/batch_layer.py" &
JOB_PID=$!

sleep 8
echo "[test_spark_failover] Killing worker pod '${WORKER_POD}' mid-execution..."
kubectl delete pod "${WORKER_POD}" -n "${NS}" --grace-period=0 --force

echo "[test_spark_failover] Waiting for Spark job completion via task retry on surviving workers..."
wait "${JOB_PID}"
echo "[test_spark_failover] Spark job succeeded despite worker loss!"

kubectl rollout status deployment/spark-worker -n "${NS}" --timeout=180s
