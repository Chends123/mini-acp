#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
PORT="${MINIACP_PORT:-18080}"
BASE_URL="${BASE_URL:-http://127.0.0.1:${PORT}}"

cd "${ROOT_DIR}"

echo "[e2e-compose] Ensuring multi-replica Docker Compose stack is up and healthy..."
docker compose up -d --build --wait

for svc in api-server scheduler controller-manager; do
  count="$(docker compose ps --status running -q "${svc}" | wc -l | tr -d ' ')"
  if [ "${count}" -lt 2 ]; then
    echo "[e2e-compose] FAIL: expected at least 2 running replicas of ${svc}, got ${count}" >&2
    docker compose ps
    exit 1
  fi
  echo "[e2e-compose] Verified ${svc}: ${count} running replicas"
done

BASE_URL="${BASE_URL}" CHECK_K8S=false bash "${SCRIPT_DIR}/e2e-verify.sh"
