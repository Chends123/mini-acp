#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [ -z "${BASE_URL:-}" ]; then
  lb_ip="$(kubectl get svc -n miniacp-system web -o jsonpath='{.status.loadBalancer.ingress[0].ip}')"
  if [ -z "${lb_ip}" ]; then
    lb_ip="$(kubectl get svc -n miniacp-system web -o jsonpath='{.status.loadBalancer.ingress[0].hostname}')"
  fi
  if [ -z "${lb_ip}" ]; then
    echo "[e2e-gke] FAIL: could not resolve external LoadBalancer address for svc/web in miniacp-system" >&2
    exit 1
  fi
  BASE_URL="http://${lb_ip}"
fi

echo "[e2e-gke] Running live GKE E2E verification against ${BASE_URL}..."
BASE_URL="${BASE_URL}" CHECK_K8S=true bash "${SCRIPT_DIR}/e2e-verify.sh"
