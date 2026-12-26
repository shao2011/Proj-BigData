#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${PROJECT_DIR}/docker-compose/docker-compose.yml"

WORKERS=2
PROFILES=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --workers)
      WORKERS="${2:?Missing worker count}"
      shift 2
      ;;
    --ha)
      PROFILES+=(--profile ha)
      shift
      ;;
    --monitoring)
      PROFILES+=(--profile monitoring)
      shift
      ;;
    *)
      echo "Usage: $0 [--workers N] [--ha] [--monitoring]" >&2
      exit 1
      ;;
  esac
done

echo "[start_compose] Building Superset dashboard zip..."
python3 "${PROJECT_DIR}/superset/build_dashboard_zip.py"

echo "[start_compose] Starting Docker Compose stack (spark-worker=${WORKERS})..."
docker-compose -f "${COMPOSE_FILE}" "${PROFILES[@]}" up -d --scale spark-worker="${WORKERS}"
docker exec -u 0 lambda-spark-master chmod 777 /tmp/spark-events || true

echo "[start_compose] Waiting for Cassandra..."
until docker exec lambda-cassandra-1 cqlsh -e "describe keyspaces" >/dev/null 2>&1; do
  sleep 5
done

echo "[start_compose] Applying Cassandra schema..."
docker exec lambda-cassandra-1 cqlsh -f /workspace/cassandra/schema.cql

echo "[start_compose] Waiting for HDFS NameNode..."
until docker exec lambda-hdfs-namenode hdfs dfsadmin -report >/dev/null 2>&1; do
  sleep 4
done
docker exec lambda-hdfs-namenode hdfs dfsadmin -safemode wait >/dev/null 2>&1 || true
docker exec lambda-hdfs-namenode hdfs dfs -mkdir -p /data/accidents/bronze/bulk /data/accidents/bronze/stream /data/accidents/silver /checkpoints /models || true

echo "[start_compose] Creating Kafka topics..."
docker exec lambda-kafka-1 kafka-topics --bootstrap-server kafka-1:9092 --create --if-not-exists \
  --topic traffic-accidents-raw --partitions 6 --replication-factor 2
docker exec lambda-kafka-1 kafka-topics --bootstrap-server kafka-1:9092 --create --if-not-exists \
  --topic traffic-accidents-dlq --partitions 3 --replication-factor 2

echo "[start_compose] Initializing Superset..."
docker exec -u 0 lambda-superset pip install --no-cache-dir "trino<0.320.0" "sqlalchemy-trino<0.5.0" || true
docker exec lambda-superset /bin/bash /app/superset_assets/superset_init.sh

echo ""
echo "=== Docker Compose Phase 1 Stack Ready ==="
echo "  HDFS NameNode UI : http://localhost:9870"
echo "  Spark Master UI  : http://localhost:8080"
echo "  Spark History UI : http://localhost:18081"
echo "  Trino UI         : http://localhost:8085"
echo "  Apache Superset  : http://localhost:${SUPERSET_PORT:-18090}  (admin / admin)"
echo "  Kafka External   : localhost:29092"
