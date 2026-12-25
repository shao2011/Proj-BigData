#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
COMPOSE_FILE="${PROJECT_DIR}/docker-compose/docker-compose.yml"
OUT_CSV="${PROJECT_DIR}/docs/benchmarks/scalability_compose_results.csv"
WORKERS_LIST=(1 2 4)

BENCH_MODE="${BENCH_MODE:-full}"
SKIP_CASSANDRA="${SKIP_CASSANDRA:-1}"
MULTIPLIER="${AMPLIFY_MULTIPLIER:-20}"

export SPARK_EXECUTOR_MEMORY="${SPARK_EXECUTOR_MEMORY:-2g}"
export SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-2g}"
export SPARK_SHUFFLE_PARTITIONS="${SPARK_SHUFFLE_PARTITIONS:-16}"
export SPARK_WORKER_CORES="${SPARK_WORKER_CORES:-2}"
export SPARK_WORKER_MEMORY="${SPARK_WORKER_MEMORY:-3g}"
export HDFS_REPLICATION="${HDFS_REPLICATION:-2}"

mkdir -p "$(dirname "${OUT_CSV}")"
if [ ! -f "${OUT_CSV}" ]; then
  echo "timestamp,dataset_mode,workers,total_cores,total_ram_gb,skip_cassandra,duration_sec,speedup_vs_1w,status" > "${OUT_CSV}"
fi

if [ "${BENCH_MODE}" = "amplified" ]; then
  AMP_CSV="/workspace/project/data/sample/amplified_bench.csv"
  echo "[scalability_compose] Preparing amplified CSV (multiplier=${MULTIPLIER})..."
  python3 "${PROJECT_DIR}/producer/data_amplifier.py" \
    --input "${PROJECT_DIR}/data/sample/2022-09-06.csv" \
    --output "${PROJECT_DIR}/data/sample/amplified_bench.csv" \
    --multiplier "${MULTIPLIER}" \
    --days 14

  echo "[scalability_compose] Loading amplified CSV to HDFS Bronze..."
  "${PROJECT_DIR}/scripts/compose_run_bulk_load.sh" "${AMP_CSV}" overwrite
else
  echo "[scalability_compose] Using existing Full Kaggle Bronze dataset on HDFS (no overwrite)."
fi

if [ "${SKIP_CASSANDRA}" = "1" ]; then
  export BATCH_EXTRA_ARGS="--skip-cassandra"
else
  export BATCH_EXTRA_ARGS=""
fi

wait_for_workers() {
  local target_w="$1"
  local waited=0
  while [ "${waited}" -lt 60 ]; do
    if python3 -c "
import urllib.request, json, sys
d = json.loads(urllib.request.urlopen('http://localhost:8080/json/', timeout=5).read().decode())
sys.exit(0 if d.get('aliveworkers') == ${target_w} and d.get('coresused', 0) == 0 else 1)
" 2>/dev/null; then
      return 0
    fi
    sleep 2
    waited=$((waited + 2))
  done
  echo "[scalability_compose] Warning: timed out waiting for aliveworkers=${target_w}" >&2
}

BASE_DURATION=""

for w in "${WORKERS_LIST[@]}"; do
  echo "[scalability_compose] Scaling spark-worker to ${w} containers (${SPARK_WORKER_CORES} cores, ${SPARK_WORKER_MEMORY} each)..."
  docker-compose -f "${COMPOSE_FILE}" up -d --no-deps --scale spark-worker="${w}" spark-worker
  wait_for_workers "${w}"

  TOTAL_CORES=$((w * SPARK_WORKER_CORES))
  MEM_NUM="${SPARK_WORKER_MEMORY%[gG]}"
  TOTAL_RAM_GB=$((w * MEM_NUM))

  START_TS=$(date +%s.%N)
  STATUS="PASS"
  if ! "${PROJECT_DIR}/scripts/compose_run_batch.sh"; then
    STATUS="FAIL"
  fi
  END_TS=$(date +%s.%N)

  DURATION=$(python3 -c "print(round(${END_TS} - ${START_TS}, 3))")
  if [ -z "${BASE_DURATION}" ]; then
    BASE_DURATION="${DURATION}"
  fi
  SPEEDUP=$(python3 -c "print(round(${BASE_DURATION} / max(${DURATION}, 0.001), 3))")
  NOW_ISO=$(date -u +"%Y-%m-%dT%H:%M:%SZ")

  echo "${NOW_ISO},${BENCH_MODE},${w},${TOTAL_CORES},${TOTAL_RAM_GB},${SKIP_CASSANDRA},${DURATION},${SPEEDUP},${STATUS}" >> "${OUT_CSV}"
  echo "[scalability_compose] workers=${w} cores=${TOTAL_CORES} ram=${TOTAL_RAM_GB}G duration=${DURATION}s speedup=${SPEEDUP}x status=${STATUS}"
  docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}" | grep -E "NAME|spark" || true
done

echo "[scalability_compose] Results appended to ${OUT_CSV}"
