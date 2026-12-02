#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if command -v gcloud >/dev/null 2>&1; then
  gcloud_sdk_root="$(gcloud info --format='value(installation.sdk_root)' 2>/dev/null || true)"
  if [ -n "${gcloud_sdk_root}" ] && [ -d "${gcloud_sdk_root}/bin" ]; then
    export PATH="${gcloud_sdk_root}/bin:${PATH}"
  fi
fi

for cmd_name in kubectl curl python3; do
  if ! command -v "${cmd_name}" >/dev/null 2>&1; then
    echo "[e2e-gke] FAIL: required CLI dependency '${cmd_name}' not found in PATH" >&2
    exit 1
  fi
done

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
BASE_URL="${BASE_URL%/}"

echo "[e2e-gke] Verifying public LoadBalancer (${BASE_URL}) blocks /api/v1/admin/* with HTTP 403..."
pub_admin_status="$(curl -sS -o /dev/null -w '%{http_code}' -X PATCH "${BASE_URL}/api/v1/admin/nodes/node-a/state" \
  -H 'Content-Type: application/json' \
  -d '{"state":"READY"}')"
if [ "${pub_admin_status}" != "403" ]; then
  echo "[e2e-gke] FAIL: expected HTTP 403 on public /api/v1/admin/*, got ${pub_admin_status}" >&2
  exit 1
fi

PF_PID=""
cleanup_pf() {
  if [ -n "${PF_PID}" ]; then
    kill "${PF_PID}" >/dev/null 2>&1 || true
    wait "${PF_PID}" >/dev/null 2>&1 || true
  fi
}
trap cleanup_pf EXIT

if [ -z "${ADMIN_BASE_URL:-}" ]; then
  pf_port="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')"
  kubectl -n miniacp-system port-forward svc/api-server "${pf_port}:8080" >/dev/null 2>&1 &
  PF_PID="$!"
  for _ in $(seq 1 20); do
    if curl -fsS "http://127.0.0.1:${pf_port}/healthz" >/dev/null 2>&1; then
      break
    fi
    sleep 0.5
  done
  curl -fsS "http://127.0.0.1:${pf_port}/healthz" >/dev/null 2>&1 || {
    echo "[e2e-gke] FAIL: kubectl port-forward to svc/api-server failed to become ready" >&2
    exit 1
  }
  ADMIN_BASE_URL="http://127.0.0.1:${pf_port}"
fi

echo "[e2e-gke] Running live GKE E2E verification against ${BASE_URL} (admin channel ${ADMIN_BASE_URL})..."
BASE_URL="${BASE_URL}" ADMIN_BASE_URL="${ADMIN_BASE_URL}" CHECK_K8S=true bash "${SCRIPT_DIR}/e2e-verify.sh"

echo "[e2e-gke] Verifying PostgreSQL ACID invariants on GKE via 'miniacp check-invariants'..."
kubectl exec -n miniacp-system deploy/api-server -- /usr/local/bin/miniacp check-invariants
echo "[e2e-gke] PASS: Live GKE E2E and AssertInvariants succeeded"
