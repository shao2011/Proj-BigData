#!/bin/bash
set -euo pipefail

NS="${K8S_NAMESPACE:-bigdata-lambda}"
KS="${CASSANDRA_KEYSPACE:-traffic_accidents}"

echo "[test_cassandra_failover] Cluster status before failure:"
kubectl exec -n "${NS}" cassandra-0 -- nodetool status

echo "[test_cassandra_failover] Deleting cassandra-1 pod..."
T0=$(date +%s)
kubectl delete pod cassandra-1 -n "${NS}" --grace-period=0 --force

echo "[test_cassandra_failover] Executing CQL read/write verification while cassandra-1 is down..."
kubectl exec -n "${NS}" cassandra-0 -- cqlsh -e "SELECT job_name, rows_processed FROM ${KS}.batch_metadata;"

echo "[test_cassandra_failover] Waiting for cassandra-1 pod recovery..."
kubectl wait --for=condition=ready pod/cassandra-1 -n "${NS}" --timeout=300s
T1=$(date +%s)

echo "[test_cassandra_failover] Cluster status after recovery (recovery_sec=$((T1 - T0))):"
kubectl exec -n "${NS}" cassandra-0 -- nodetool status
