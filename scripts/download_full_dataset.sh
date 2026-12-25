#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
OUT_DIR="${PROJECT_DIR}/data/full"
ZIP_FILE="${OUT_DIR}/us-accidents.zip"
LOG_FILE="${OUT_DIR}/download.log"
DONE_FILE="${OUT_DIR}/.download_done"
URL="https://www.kaggle.com/api/v1/datasets/download/sobhanmoosavi/us-accidents"

mkdir -p "${OUT_DIR}"
rm -f "${DONE_FILE}"

{
  echo "[$(date -u +"%Y-%m-%dT%H:%M:%SZ")] Starting download: ${URL}"
  curl -L -C - --fail --retry 5 --retry-delay 5 -o "${ZIP_FILE}" "${URL}"
  echo "[$(date -u +"%Y-%m-%dT%H:%M:%SZ")] Verifying zip archive..."
  unzip -tq "${ZIP_FILE}"
  echo "[$(date -u +"%Y-%m-%dT%H:%M:%SZ")] Extracting zip to ${OUT_DIR}..."
  unzip -o "${ZIP_FILE}" -d "${OUT_DIR}"
  date -u +"%Y-%m-%dT%H:%M:%SZ" > "${DONE_FILE}"
  echo "[$(date -u +"%Y-%m-%dT%H:%M:%SZ")] Download & extraction complete."
  ls -lh "${OUT_DIR}"
} 2>&1 | tee -a "${LOG_FILE}"
