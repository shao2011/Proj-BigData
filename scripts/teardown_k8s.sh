#!/bin/bash
set -euo pipefail

NS="${K8S_NAMESPACE:-bigdata-lambda}"
CLUSTER_NAME="${KIND_CLUSTER_NAME:-bigdata-cluster}"
MODE="${1:---namespace}"

if [ "${MODE}" = "--cluster" ]; then
  echo "[teardown_k8s] Deleting kind cluster '${CLUSTER_NAME}'..."
  kind delete cluster --name "${CLUSTER_NAME}"
else
  echo "[teardown_k8s] Deleting namespace '${NS}'..."
  kubectl delete namespace "${NS}" --ignore-not-found
fi
