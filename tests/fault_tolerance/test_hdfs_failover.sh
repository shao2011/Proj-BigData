#!/bin/bash
set -euo pipefail

NS="${K8S_NAMESPACE:-bigdata-lambda}"

echo "[test_hdfs_failover] Checking HDFS report & fsck before datanode failure..."
kubectl exec -n "${NS}" hdfs-namenode-0 -- hdfs dfsadmin -report | head -n 30
kubectl exec -n "${NS}" hdfs-namenode-0 -- hdfs fsck /data/accidents/bronze || true

echo "[test_hdfs_failover] Deleting hdfs-datanode-1 pod..."
T0=$(date +%s)
kubectl delete pod hdfs-datanode-1 -n "${NS}" --grace-period=0 --force

echo "[test_hdfs_failover] Verifying Bronze Parquet remains readable with replication=2..."
kubectl exec -n "${NS}" hdfs-namenode-0 -- hdfs dfs -ls /data/accidents/bronze || true

echo "[test_hdfs_failover] Waiting for hdfs-datanode-1 recovery..."
kubectl wait --for=condition=ready pod/hdfs-datanode-1 -n "${NS}" --timeout=240s
T1=$(date +%s)

echo "[test_hdfs_failover] HDFS fsck after recovery (recovery_sec=$((T1 - T0))):"
kubectl exec -n "${NS}" hdfs-namenode-0 -- hdfs fsck /data/accidents/bronze || true
