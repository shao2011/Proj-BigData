#!/bin/bash
set -euo pipefail

NS="${K8S_NAMESPACE:-bigdata-lambda}"
START_DATE="${1:-}"
END_DATE="${2:-}"
STATES="${3:-}"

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

SPARK_POD="$(kubectl get pods -n "${NS}" -l app=spark-master -o jsonpath='{.items[0].metadata.name}')"
echo "[run_batch_k8s] Submitting batch_layer.py via spark-master pod '${SPARK_POD}'..."

kubectl exec -n "${NS}" "${SPARK_POD}" -- /bin/bash -c \
  "mkdir -p /tmp/.ivy2 && /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --conf spark.executorEnv.PYTHONPATH=/workspace/project/spark_jobs \
    --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.0 \
    /workspace/project/spark_jobs/batch/batch_layer.py ${EXTRA_ARGS}"
