#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
NS="${K8S_NAMESPACE:-bigdata-lambda}"

echo "[run_streaming_k8s] Starting Bronze Archiver and Speed Layer Streaming deployments..."
kubectl apply -f "${PROJECT_DIR}/k8s/jobs/spark-bronze-job.yaml"
kubectl apply -f "${PROJECT_DIR}/k8s/jobs/spark-streaming-job.yaml"

kubectl rollout status deployment/spark-bronze-archiver -n "${NS}" --timeout=180s
kubectl rollout status deployment/spark-speed-layer -n "${NS}" --timeout=180s
kubectl get pods -n "${NS}" -l "app in (spark-bronze-archiver,spark-speed-layer)"
