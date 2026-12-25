#!/bin/bash
set -euo pipefail

NS="${K8S_NAMESPACE:-bigdata-lambda}"
TOPIC="${KAFKA_TOPIC:-traffic-accidents-raw}"

echo "[test_kafka_failover] Inspecting topic metadata before pod deletion..."
kubectl exec -n "${NS}" kafka-0 -- kafka-topics --bootstrap-server kafka:9092 --describe --topic "${TOPIC}"

echo "[test_kafka_failover] Deleting kafka-1 pod to simulate broker crash..."
T0=$(date +%s)
kubectl delete pod kafka-1 -n "${NS}" --grace-period=0 --force

echo "[test_kafka_failover] Verifying leader re-election & availability on remaining brokers..."
kubectl exec -n "${NS}" kafka-0 -- kafka-topics --bootstrap-server kafka:9092 --describe --topic "${TOPIC}"

echo "[test_kafka_failover] Waiting for kafka-1 StatefulSet recovery..."
kubectl wait --for=condition=ready pod/kafka-1 -n "${NS}" --timeout=240s
T1=$(date +%s)

echo "[test_kafka_failover] Topic ISR after recovery (recovery_sec=$((T1 - T0))):"
kubectl exec -n "${NS}" kafka-0 -- kafka-topics --bootstrap-server kafka:9092 --describe --topic "${TOPIC}"
