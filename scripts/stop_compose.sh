#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${PROJECT_DIR}/docker-compose/docker-compose.yml"

if [ "${1:-}" = "--volumes" ]; then
  echo "[stop_compose] Stopping stack and removing volumes..."
  docker-compose -f "${COMPOSE_FILE}" --profile ha --profile monitoring down -v
else
  echo "[stop_compose] Stopping stack (preserving volumes)..."
  docker-compose -f "${COMPOSE_FILE}" --profile ha --profile monitoring down
fi
