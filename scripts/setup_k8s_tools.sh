#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
BIN_DIR="${HOME}/.local/bin"
CLUSTER_NAME="${KIND_CLUSTER_NAME:-bigdata-cluster}"

mkdir -p "${BIN_DIR}"
export PATH="${BIN_DIR}:${PATH}"

if ! command -v docker >/dev/null 2>&1; then
  echo "[setup_k8s_tools] ERROR: docker binary not found." >&2
  exit 1
fi

if ! docker info >/dev/null 2>&1; then
  echo "[setup_k8s_tools] ERROR: Docker daemon is not running or not accessible by current user." >&2
  exit 1
fi

if ! command -v kubectl >/dev/null 2>&1; then
  KUBECTL_VER="${KUBECTL_VERSION:-v1.29.4}"
  echo "[setup_k8s_tools] Installing kubectl ${KUBECTL_VER} into ${BIN_DIR}..."
  curl -fsSL "https://dl.k8s.io/release/${KUBECTL_VER}/bin/linux/amd64/kubectl" -o "${BIN_DIR}/kubectl"
  chmod +x "${BIN_DIR}/kubectl"
fi

if ! command -v kind >/dev/null 2>&1; then
  KIND_VER="${KIND_VERSION:-v0.22.0}"
  echo "[setup_k8s_tools] Installing kind ${KIND_VER} into ${BIN_DIR}..."
  curl -fsSL "https://kind.sigs.k8s.io/dl/${KIND_VER}/kind-linux-amd64" -o "${BIN_DIR}/kind"
  chmod +x "${BIN_DIR}/kind"
fi

if kind get clusters 2>/dev/null | grep -qx "${CLUSTER_NAME}"; then
  echo "[setup_k8s_tools] kind cluster '${CLUSTER_NAME}' already exists."
else
  echo "[setup_k8s_tools] Creating 4-node kind cluster '${CLUSTER_NAME}'..."
  kind create cluster --name "${CLUSTER_NAME}" --config "${PROJECT_DIR}/k8s/kind-config.yaml"
fi

kubectl cluster-info --context "kind-${CLUSTER_NAME}"
kubectl get nodes -o wide
