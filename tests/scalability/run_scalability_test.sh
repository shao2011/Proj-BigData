#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
NS="${K8S_NAMESPACE:-bigdata-lambda}"
OUT_CSV="${PROJECT_DIR}/docs/benchmarks/scalability_results.csv"
WORKERS_LIST=(1 2 4)
MULTIPLIER="${AMPLIFY_MULTIPLIER:-20}"

mkdir -p "$(dirname "${OUT_CSV}")"
if [ ! -f "${OUT_CSV}" ]; then
  echo "timestamp,workers,rows_multiplier,duration_sec,speedup_vs_1w,status" > "${OUT_CSV}"
fi

SPARK_POD="$(kubectl get pods -n "${NS}" -l app=spark-master -o jsonpath='{.items[0].metadata.name}')"
AMP_CSV="/workspace/project/data/sample/amplified_bench.csv"

echo "[scalability] Preparing amplified benchmark CSV (multiplier=${MULTIPLIER})..."
python3 "${PROJECT_DIR}/producer/data_amplifier.py" \
  --input "${PROJECT_DIR}/data/sample/2022-09-06.csv" \
  --output "${PROJECT_DIR}/data/sample/amplified_bench.csv" \
  --multiplier "${MULTIPLIER}" \
  --days 14

echo "[scalability] Loading benchmark CSV to HDFS Bronze..."
kubectl exec -n "${NS}" "${SPARK_POD}" -- /bin/bash -c \
  "mkdir -p /tmp/.ivy2 && /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --conf spark.executorEnv.PYTHONPATH=/workspace/project/spark_jobs \
    /workspace/project/spark_jobs/ingestion/csv_bulk_to_hdfs.py \
    --input-csv file://${AMP_CSV} --mode overwrite"

BASE_DURATION=""

for w in "${WORKERS_LIST[@]}"; do
  echo "[scalability] Scaling spark-worker deployment to ${w} replicas..."
  kubectl scale deployment spark-worker -n "${NS}" --replicas="${w}"
  kubectl rollout status deployment/spark-worker -n "${NS}" --timeout=300s
  sleep 10

  START_TS=$(date +%s.%N)
  STATUS="PASS"
  if ! kubectl exec -n "${NS}" "${SPARK_POD}" -- /bin/bash -c \
    "mkdir -p /tmp/.ivy2 && /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      --conf spark.jars.ivy=/tmp/.ivy2 \
      --conf spark.executorEnv.PYTHONPATH=/workspace/project/spark_jobs \
      --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.0 \
      /workspace/project/spark_jobs/batch/batch_layer.py"; then
    STATUS="FAIL"
  fi
  END_TS=$(date +%s.%N)

  DURATION=$(python3 -c "print(round(${END_TS} - ${START_TS}, 3))")
  if [ -z "${BASE_DURATION}" ]; then
    BASE_DURATION="${DURATION}"
  fi
  SPEEDUP=$(python3 -c "print(round(${BASE_DURATION} / max(${DURATION}, 0.001), 3))")
  NOW_ISO=$(date -u +"%Y-%m-%dT%H:%M:%SZ")

  echo "${NOW_ISO},${w},${MULTIPLIER},${DURATION},${SPEEDUP},${STATUS}" >> "${OUT_CSV}"
  echo "[scalability] workers=${w} duration=${DURATION}s speedup=${SPEEDUP}x status=${STATUS}"
  kubectl top pods -n "${NS}" -l app=spark-worker 2>/dev/null || true
done

echo "[scalability] Results written to ${OUT_CSV}"
