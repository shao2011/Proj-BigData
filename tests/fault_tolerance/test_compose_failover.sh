#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
COMPOSE_FILE="${PROJECT_DIR}/docker-compose/docker-compose.yml"
TOPIC="${KAFKA_TOPIC:-traffic-accidents-raw}"
PROBE_TOPIC="failover-probe-topic"
KS="${CASSANDRA_KEYSPACE:-traffic_accidents}"
OUT_CSV="${PROJECT_DIR}/docs/benchmarks/failover_compose_results.csv"

mkdir -p "$(dirname "${OUT_CSV}")"
echo "timestamp,component,fault_injected,rto_sec,rpo_status,service_continuity,status" > "${OUT_CSV}"

record_result() {
  local component="$1"
  local fault="$2"
  local rto="$3"
  local rpo="$4"
  local continuity="$5"
  local status="$6"
  local now_iso
  now_iso=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
  echo "${now_iso},${component},${fault},${rto},${rpo},${continuity},${status}" >> "${OUT_CSV}"
}

echo "=== 1. Kafka Broker Failover Test (RF=2, min.insync.replicas=2) ==="
docker exec lambda-kafka-1 kafka-topics --bootstrap-server kafka-1:9092 --delete --if-exists --topic "${PROBE_TOPIC}" >/dev/null 2>&1 || true
docker exec lambda-kafka-1 kafka-topics --bootstrap-server kafka-1:9092 --create --if-not-exists \
  --topic "${PROBE_TOPIC}" --partitions 3 --replication-factor 2 >/dev/null
seq 1 10 | awk '{print "probe-msg-" $1}' | docker exec -i lambda-kafka-1 kafka-console-producer \
  --bootstrap-server kafka-1:9092 --topic "${PROBE_TOPIC}" --request-required-acks all >/dev/null 2>&1

docker stop lambda-kafka-2 >/dev/null
echo "[failover] lambda-kafka-2 stopped. Verifying committed read (RPO=0)..."
READ_DURING_OUTAGE=$(docker exec lambda-kafka-1 kafka-console-consumer \
  --bootstrap-server kafka-1:9092 --topic "${PROBE_TOPIC}" \
  --from-beginning --max-messages 10 --timeout-ms 15000 2>/dev/null | grep -c "^probe-msg-" || true)
echo "[failover] Read ${READ_DURING_OUTAGE}/10 committed messages while kafka-2 down."

T0=$(date +%s.%N)
docker start lambda-kafka-2 >/dev/null
WAITED=0
while [ "${WAITED}" -lt 90 ]; do
  UNDER_ISR=$(docker exec lambda-kafka-1 kafka-topics --bootstrap-server kafka-1:9092 --describe --topic "${TOPIC}" 2>/dev/null \
    | awk '/Isr:/ {for (i=1;i<=NF;i++) if ($i=="Isr:") print $(i+1)}' \
    | awk -F',' 'NF < 2 {c++} END {print c+0}')
  if [ "${UNDER_ISR}" -eq 0 ]; then
    break
  fi
  sleep 2
  WAITED=$((WAITED + 2))
done
T1=$(date +%s.%N)
KAFKA_RTO=$(python3 -c "print(round(${T1} - ${T0}, 2))")
READ_AFTER=$(docker exec lambda-kafka-1 kafka-console-consumer \
  --bootstrap-server kafka-1:9092 --topic "${PROBE_TOPIC}" \
  --from-beginning --max-messages 10 --timeout-ms 15000 2>/dev/null | grep -c "^probe-msg-" || true)
docker exec lambda-kafka-1 kafka-topics --bootstrap-server kafka-1:9092 --delete --if-exists --topic "${PROBE_TOPIC}" >/dev/null 2>&1 || true

KAFKA_STATUS="PASS"
if [ "${READ_DURING_OUTAGE}" -ne 10 ] || [ "${READ_AFTER}" -ne 10 ]; then
  KAFKA_STATUS="FAIL"
fi
record_result "Kafka" "stop_lambda-kafka-2" "${KAFKA_RTO}" "RPO=0 (${READ_AFTER}/10)" "Reads OK; writes paused per min.isr=2" "${KAFKA_STATUS}"
echo "[failover] Kafka RTO=${KAFKA_RTO}s status=${KAFKA_STATUS}"

echo ""
echo "=== 2. HDFS DataNode Failover Test (dfs.replication=2) ==="
SAMPLE_PARQUET=$(docker exec lambda-hdfs-namenode hdfs dfs -ls /data/accidents/bronze/bulk/year_month=2023-03 \
  | awk '/\.parquet$/ {print $NF; exit}')
docker stop lambda-hdfs-datanode-2 >/dev/null
echo "[failover] lambda-hdfs-datanode-2 stopped. Reading Bronze Parquet directly..."
BYTES_READ=$(docker exec lambda-hdfs-namenode hdfs dfs -Ddfs.client.use.datanode.hostname=false -cat "${SAMPLE_PARQUET}" | wc -c)
echo "[failover] Read ${BYTES_READ} bytes from ${SAMPLE_PARQUET} with 1 DataNode down."

T0=$(date +%s.%N)
docker start lambda-hdfs-datanode-2 >/dev/null
WAITED=0
while [ "${WAITED}" -lt 90 ]; do
  LIVE_DN=$(docker exec lambda-hdfs-namenode hdfs dfsadmin -report 2>/dev/null | awk '/Live datanodes/ {gsub(/[^0-9]/,"",$3); print $3}' | head -n 1 || true)
  if [ "${LIVE_DN:-0}" -ge 2 ]; then
    break
  fi
  sleep 2
  WAITED=$((WAITED + 2))
done
T1=$(date +%s.%N)
HDFS_RTO=$(python3 -c "print(round(${T1} - ${T0}, 2))")
FSCK_OK=$(docker exec lambda-hdfs-namenode hdfs fsck /data/accidents/bronze 2>/dev/null | grep -c "is HEALTHY" || true)

HDFS_STATUS="PASS"
if [ "${BYTES_READ}" -le 0 ] || [ "${FSCK_OK}" -eq 0 ]; then
  HDFS_STATUS="FAIL"
fi
record_result "HDFS" "stop_lambda-hdfs-datanode-2" "${HDFS_RTO}" "RPO=0 (${BYTES_READ}B read)" "Zero-downtime reads" "${HDFS_STATUS}"
echo "[failover] HDFS RTO=${HDFS_RTO}s status=${HDFS_STATUS}"

echo ""
echo "=== 3. Spark Worker Failover Test (mid-job worker kill) ==="
WORKER_ID=$(docker-compose -f "${COMPOSE_FILE}" ps -q spark-worker | head -n 1)
if [ -n "${WORKER_ID}" ]; then
  SPARK_EXECUTOR_MEMORY=4g SPARK_DRIVER_MEMORY=4g SPARK_SHUFFLE_PARTITIONS=64 \
    BATCH_EXTRA_ARGS="--skip-cassandra --silver-path hdfs://hdfs-namenode:9000/tmp/failover_silver" \
    "${PROJECT_DIR}/scripts/compose_run_batch.sh" 2022-01-01 2022-12-31 "" &
  JOB_PID=$!

  WAITED=0
  while [ "${WAITED}" -lt 60 ]; do
    if python3 -c "
import urllib.request, json, sys
d = json.loads(urllib.request.urlopen('http://localhost:8080/json/', timeout=5).read().decode())
sys.exit(0 if len(d.get('activeapps', [])) >= 1 and d.get('coresused', 0) > 0 else 1)
" 2>/dev/null; then
      break
    fi
    sleep 2
    WAITED=$((WAITED + 2))
  done
  sleep 8
  echo "[failover] Stopping Spark worker container ${WORKER_ID} mid-job..."
  docker stop "${WORKER_ID}" >/dev/null

  SPARK_JOB_OK="PASS"
  if ! wait "${JOB_PID}"; then
    SPARK_JOB_OK="FAIL"
  fi

  T0=$(date +%s.%N)
  docker start "${WORKER_ID}" >/dev/null
  WAITED=0
  while [ "${WAITED}" -lt 60 ]; do
    if python3 -c "
import urllib.request, json, sys
d = json.loads(urllib.request.urlopen('http://localhost:8080/json/', timeout=5).read().decode())
sys.exit(0 if d.get('aliveworkers', 0) >= 2 else 1)
" 2>/dev/null; then
      break
    fi
    sleep 2
    WAITED=$((WAITED + 2))
  done
  T1=$(date +%s.%N)
  SPARK_RTO=$(python3 -c "print(round(${T1} - ${T0}, 2))")
  docker exec lambda-hdfs-namenode hdfs dfs -rm -r -f /tmp/failover_silver >/dev/null 2>&1 || true
  record_result "Spark" "stop_spark-worker_mid_job" "${SPARK_RTO}" "RPO=0 (DAG retry)" "Job completed exit=0" "${SPARK_JOB_OK}"
  echo "[failover] Spark Worker RTO=${SPARK_RTO}s status=${SPARK_JOB_OK}"
else
  echo "[failover] No spark-worker container running; skipping Spark failover."
fi

echo ""
echo "=== 4. Cassandra HA Failover Test (RF=2, LOCAL_ONE) ==="
if docker ps --format '{{.Names}}' | grep -qx "lambda-cassandra-2"; then
  docker stop lambda-cassandra-2 >/dev/null
  echo "[failover] lambda-cassandra-2 stopped. Verifying CQL reads on lambda-cassandra-1..."
  META_ROWS=$(docker exec lambda-cassandra-1 cqlsh -e "SELECT rows_processed FROM ${KS}.batch_metadata;" | awk '/[0-9]+/ {print $1}' | head -n 1 || true)
  STATE_CNT=$(docker exec lambda-cassandra-1 cqlsh -e "SELECT COUNT(*) FROM ${KS}.batch_state_risk_summary;" | awk '/[0-9]+/ {print $1}' | head -n 1 || true)

  T0=$(date +%s.%N)
  docker start lambda-cassandra-2 >/dev/null
  WAITED=0
  while [ "${WAITED}" -lt 120 ]; do
    UN_COUNT=$(docker exec lambda-cassandra-1 nodetool status 2>/dev/null | grep -c "^UN " || true)
    if [ "${UN_COUNT}" -ge 3 ]; then
      break
    fi
    sleep 2
    WAITED=$((WAITED + 2))
  done
  T1=$(date +%s.%N)
  CASS_RTO=$(python3 -c "print(round(${T1} - ${T0}, 2))")
  CASS_STATUS="PASS"
  if [ "${META_ROWS:-0}" -ne 7728394 ] || [ "${STATE_CNT:-0}" -ne 49 ]; then
    CASS_STATUS="FAIL"
  fi
  record_result "Cassandra" "stop_lambda-cassandra-2" "${CASS_RTO}" "RPO=0 (rows=${META_ROWS:-0})" "Zero-downtime CQL reads" "${CASS_STATUS}"
  echo "[failover] Cassandra RTO=${CASS_RTO}s status=${CASS_STATUS}"
else
  echo "[failover] lambda-cassandra-2 not running (start with './scripts/start_compose.sh --ha')."
fi

echo ""
echo "=== Failover Summary (${OUT_CSV}) ==="
cat "${OUT_CSV}"
