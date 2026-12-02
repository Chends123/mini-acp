#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:${MINIACP_PORT:-18080}}"
BASE_URL="${BASE_URL%/}"
ADMIN_BASE_URL="${ADMIN_BASE_URL:-${BASE_URL}}"
ADMIN_BASE_URL="${ADMIN_BASE_URL%/}"
CHECK_K8S="${CHECK_K8S:-false}"
WORKLOAD_NAMESPACE="${WORKLOAD_NAMESPACE:-miniacp-workloads}"
RUN_ID="$(date +%s)-$$"
NODES_MUTATED_BY_E2E="false"

log() {
  printf '[e2e] %s\n' "$*"
}

fail() {
  printf '[e2e] FAIL: %s\n' "$*" >&2
  exit 1
}

for cmd_name in curl python3; do
  command -v "${cmd_name}" >/dev/null 2>&1 || fail "required CLI dependency '${cmd_name}' not found in PATH"
done
if [ "${CHECK_K8S}" = "true" ]; then
  command -v kubectl >/dev/null 2>&1 || fail "required CLI dependency 'kubectl' not found in PATH when CHECK_K8S=true"
fi

cleanup() {
  if [ "${NODES_MUTATED_BY_E2E}" != "true" ]; then
    return 0
  fi
  # Restore node admin states only when this E2E run reached the node-mutation phase.
  for node in node-a node-a-02; do
    curl -fsS -X PATCH "${ADMIN_BASE_URL}/api/v1/admin/nodes/${node}/state" \
      -H 'Content-Type: application/json' \
      -d '{"state":"READY"}' >/dev/null 2>&1 || true
  done
}
trap cleanup EXIT

json_get() {
  python3 -c '
import json, sys
data = json.load(sys.stdin)
cur = data
for part in sys.argv[1].split("."):
    if isinstance(cur, list):
        cur = cur[int(part)]
    else:
        cur = cur[part]
if cur is None:
    print("null")
elif isinstance(cur, bool):
    print("true" if cur else "false")
elif isinstance(cur, (dict, list)):
    print(json.dumps(cur))
else:
    print(cur)
' "$1"
}

http_request_target() {
  local target_base="$1"
  local method="$2"
  local path="$3"
  local body="${4:-}"
  local extra_header="${5:-}"
  local tmp_body
  tmp_body="$(mktemp)"
  local code
  if [ -n "${body}" ] && [ -n "${extra_header}" ]; then
    code="$(curl -sS -o "${tmp_body}" -w '%{http_code}' -X "${method}" \
      -H 'Content-Type: application/json' \
      -H "${extra_header}" \
      -d "${body}" \
      "${target_base}${path}")"
  elif [ -n "${body}" ]; then
    code="$(curl -sS -o "${tmp_body}" -w '%{http_code}' -X "${method}" \
      -H 'Content-Type: application/json' \
      -d "${body}" \
      "${target_base}${path}")"
  elif [ -n "${extra_header}" ]; then
    code="$(curl -sS -o "${tmp_body}" -w '%{http_code}' -X "${method}" \
      -H "${extra_header}" \
      "${target_base}${path}")"
  else
    code="$(curl -sS -o "${tmp_body}" -w '%{http_code}' -X "${method}" "${target_base}${path}")"
  fi
  HTTP_STATUS="${code}"
  HTTP_BODY="$(cat "${tmp_body}")"
  rm -f "${tmp_body}"
}

http_request() {
  http_request_target "${BASE_URL}" "$@"
}

http_admin_request() {
  http_request_target "${ADMIN_BASE_URL}" "$@"
}

wait_for_condition() {
  local timeout_sec="$1"
  local desc="$2"
  shift 2
  local deadline=$(( $(date +%s) + timeout_sec ))
  while true; do
    if "$@"; then
      return 0
    fi
    if [ "$(date +%s)" -ge "${deadline}" ]; then
      fail "timed out after ${timeout_sec}s waiting for: ${desc}"
    fi
    sleep 1
  done
}

check_all_nodes_ready_free() {
  local resp
  resp="$(curl -fsS "${BASE_URL}/api/v1/nodes")" || return 1
  printf '%s' "${resp}" | python3 -c '
import json, sys
data = json.load(sys.stdin)
items = data.get("items", [])
want = {"node-h100-01", "node-h100-02", "node-a", "node-a-02", "node-b", "node-b-02"}
got = {n["node_id"] for n in items}
if got != want:
    sys.exit(1)
total = sum(n["total_gpus"] for n in items)
free = sum(n["free_gpus"] for n in items)
ready = all(n["state"] == "READY" for n in items)
sys.exit(0 if (total == 28 and free == 28 and ready) else 1)
'
}

check_task_status() {
  local task_id="$1"
  local want_status="$2"
  local resp
  resp="$(curl -fsS "${BASE_URL}/api/v1/tasks/${task_id}")" || return 1
  local st
  st="$(printf '%s' "${resp}" | json_get status)"
  [ "${st}" = "${want_status}" ]
}

check_task_wait_reason_prefix() {
  local task_id="$1"
  local prefix="$2"
  local resp
  resp="$(curl -fsS "${BASE_URL}/api/v1/tasks/${task_id}")" || return 1
  local st wr
  st="$(printf '%s' "${resp}" | json_get status)"
  wr="$(printf '%s' "${resp}" | json_get wait_reason)"
  [ "${st}" = "QUEUED" ] && [[ "${wr}" == "${prefix}"* ]]
}

check_task_running_on_node_attempt() {
  local task_id="$1"
  local want_node="$2"
  local want_attempt="$3"
  local resp
  resp="$(curl -fsS "${BASE_URL}/api/v1/tasks/${task_id}")" || return 1
  printf '%s' "${resp}" | python3 -c '
import json, sys
d = json.load(sys.stdin)
want_node, want_att = sys.argv[1], int(sys.argv[2])
ok = (
    d.get("status") == "RUNNING"
    and d.get("assigned_node_id") == want_node
    and d.get("current_attempt") == want_att
)
sys.exit(0 if ok else 1)
' "${want_node}" "${want_attempt}"
}

check_task_k8s_running() {
  local task_id="$1"
  local want_attempt="$2"
  local resp
  resp="$(curl -fsS "${BASE_URL}/api/v1/tasks/${task_id}")" || return 1
  printf '%s' "${resp}" | python3 -c '
import json, sys
d = json.load(sys.stdin)
want_att = int(sys.argv[1])
for att in d.get("attempts", []):
    if att.get("attempt_no") == want_att and att.get("k8s_phase") == "Running":
        sys.exit(0)
sys.exit(1)
' "${want_attempt}"
}

check_node_state() {
  local node_id="$1"
  local want_state="$2"
  local resp
  resp="$(curl -fsS "${BASE_URL}/api/v1/nodes")" || return 1
  printf '%s' "${resp}" | python3 -c '
import json, sys
node_id, want_state = sys.argv[1], sys.argv[2]
for n in json.load(sys.stdin).get("items", []):
    if n.get("node_id") == node_id and n.get("state") == want_state:
        sys.exit(0)
sys.exit(1)
' "${node_id}" "${want_state}"
}

log "Target BASE_URL=${BASE_URL} ADMIN_BASE_URL=${ADMIN_BASE_URL} (CHECK_K8S=${CHECK_K8S})"

# 1. Probes, SPA HTML + JS bundle, and Prometheus metrics
log "1/7 Checking /healthz, /readyz, SPA assets, and /metrics..."
http_request GET "/healthz"
[ "${HTTP_STATUS}" = "200" ] || fail "GET /healthz returned ${HTTP_STATUS}: ${HTTP_BODY}"
[ "$(printf '%s' "${HTTP_BODY}" | json_get status)" = "ok" ] || fail "unexpected /healthz body: ${HTTP_BODY}"

http_request GET "/readyz"
[ "${HTTP_STATUS}" = "200" ] || fail "GET /readyz returned ${HTTP_STATUS}: ${HTTP_BODY}"
[ "$(printf '%s' "${HTTP_BODY}" | json_get status)" = "ready" ] || fail "unexpected /readyz body: ${HTTP_BODY}"

spa_html="$(curl -fsS "${BASE_URL}/")"
printf '%s' "${spa_html}" | grep -q '<div id="root">' || fail "SPA index.html missing root mount div"
js_asset="$(printf '%s' "${spa_html}" | grep -oE '/assets/[^"]+\.js' | head -n 1 || true)"
[ -n "${js_asset}" ] || fail "SPA index.html did not reference a built /assets/*.js bundle"
asset_code="$(curl -sS -o /dev/null -w '%{http_code}' "${BASE_URL}${js_asset}")"
[ "${asset_code}" = "200" ] || fail "GET ${js_asset} returned HTTP ${asset_code}"
log "    SPA verified (index.html + ${js_asset} -> HTTP 200)"

wait_for_condition 60 "all 6 virtual GPU nodes (28 GPUs) READY and free" check_all_nodes_ready_free

metrics_body="$(curl -fsS "${BASE_URL}/metrics")"
printf '%s\n' "${metrics_body}" | grep -q '^miniacp_gpu_slots_total 28$' || fail "/metrics missing miniacp_gpu_slots_total 28"
printf '%s\n' "${metrics_body}" | grep -q '^miniacp_nodes_by_state{state="READY"} 6$' || fail "/metrics missing 6 READY nodes"
log "    /healthz, /readyz, and /metrics (28 GPU slots, 6 READY nodes) verified"

# Optional K8s node verification (GKE)
if [ "${CHECK_K8S}" = "true" ]; then
  log "    Verifying Kubernetes nodes (real worker nodes + 6 virtual KWOK GPU nodes)..."
  kwok_ready_count="$(kubectl get nodes -l miniacp.io/managed-gpu-node=true -o json | python3 -c '
import json, sys
items = json.load(sys.stdin).get("items", [])
ready = sum(
    1 for n in items
    if any(c.get("type") == "Ready" and c.get("status") == "True" for c in n.get("status", {}).get("conditions", []))
)
print(ready)
')"
  [ "${kwok_ready_count}" = "6" ] || fail "expected 6 Ready KWOK GPU nodes in Kubernetes, got ${kwok_ready_count}"
  total_k8s_nodes="$(kubectl get nodes --no-headers | wc -l | tr -d ' ')"
  log "    Kubernetes reports ${total_k8s_nodes} total nodes (${kwok_ready_count} virtual KWOK GPU nodes Ready)"
fi

# 2. Idempotency-Key replay (201 -> 200 -> 409) and timed completion
log "2/7 Testing Idempotency-Key replay (201 -> 200 -> 409) and timed completion..."
idem_key="e2e-idem-${RUN_ID}"
idem_payload="{\"name\":\"e2e-idem-${RUN_ID}\",\"gpu_count\":1,\"flavor\":\"gpu-2x\",\"priority\":1,\"run_duration_sec\":5}"

http_request POST "/api/v1/tasks" "${idem_payload}" "Idempotency-Key: ${idem_key}"
[ "${HTTP_STATUS}" = "201" ] || fail "first Idempotency-Key POST expected 201, got ${HTTP_STATUS}: ${HTTP_BODY}"
idem_task_id="$(printf '%s' "${HTTP_BODY}" | json_get task_id)"

http_request POST "/api/v1/tasks" "${idem_payload}" "Idempotency-Key: ${idem_key}"
[ "${HTTP_STATUS}" = "200" ] || fail "idempotent replay POST expected 200, got ${HTTP_STATUS}: ${HTTP_BODY}"
replay_task_id="$(printf '%s' "${HTTP_BODY}" | json_get task_id)"
[ "${replay_task_id}" = "${idem_task_id}" ] || fail "idempotent replay returned different task_id (${replay_task_id} != ${idem_task_id})"

mismatch_payload="{\"name\":\"e2e-idem-${RUN_ID}\",\"gpu_count\":2,\"flavor\":\"gpu-2x\",\"priority\":1,\"run_duration_sec\":5}"
http_request POST "/api/v1/tasks" "${mismatch_payload}" "Idempotency-Key: ${idem_key}"
[ "${HTTP_STATUS}" = "409" ] || fail "mismatched Idempotency-Key POST expected 409, got ${HTTP_STATUS}: ${HTTP_BODY}"

wait_for_condition 45 "idempotent task ${idem_task_id} COMPLETED" check_task_status "${idem_task_id}" "COMPLETED"
log "    Idempotency-Key (201 -> 200 -> 409) and timed KWOK completion verified"

# 3. Over-capacity rejection (422)
log "3/7 Testing over-capacity admission rejection (422)..."
http_request POST "/api/v1/tasks" "{\"name\":\"e2e-too-big-${RUN_ID}\",\"gpu_count\":16,\"run_duration_sec\":5}"
[ "${HTTP_STATUS}" = "422" ] || fail "over-capacity POST expected 422, got ${HTTP_STATUS}: ${HTTP_BODY}"
log "    Over-capacity rejection (422 INADMISSIBLE) verified"

# 4. Best-fit binpacking + drain reservation on gpu-4x
log "4/7 Testing best-fit binpacking and drain reservation on gpu-4x..."
http_request POST "/api/v1/tasks" "{\"name\":\"e2e-bp-2gpu-${RUN_ID}\",\"gpu_count\":2,\"flavor\":\"gpu-4x\",\"priority\":1,\"run_duration_sec\":22}"
[ "${HTTP_STATUS}" = "201" ] || fail "binpack 2-GPU submit failed (${HTTP_STATUS}): ${HTTP_BODY}"
bp1_id="$(printf '%s' "${HTTP_BODY}" | json_get task_id)"
wait_for_condition 20 "binpack 2-GPU task RUNNING" check_task_status "${bp1_id}" "RUNNING"
bp1_node="$(curl -fsS "${BASE_URL}/api/v1/tasks/${bp1_id}" | json_get assigned_node_id)"

http_request POST "/api/v1/tasks" "{\"name\":\"e2e-bp-1gpu-${RUN_ID}\",\"gpu_count\":1,\"flavor\":\"gpu-4x\",\"priority\":1,\"run_duration_sec\":22}"
[ "${HTTP_STATUS}" = "201" ] || fail "binpack 1-GPU submit failed (${HTTP_STATUS}): ${HTTP_BODY}"
bp2_id="$(printf '%s' "${HTTP_BODY}" | json_get task_id)"
wait_for_condition 20 "binpack 1-GPU task RUNNING" check_task_status "${bp2_id}" "RUNNING"
bp2_node="$(curl -fsS "${BASE_URL}/api/v1/tasks/${bp2_id}" | json_get assigned_node_id)"
[ "${bp1_node}" = "${bp2_node}" ] || fail "best-fit binpacking expected 1-GPU task on ${bp1_node}, got ${bp2_node}"
log "    Best-fit binpacking confirmed: 2-GPU and 1-GPU tasks co-located on ${bp1_node}"

# Occupy the second gpu-4x node with a 4-GPU task so both gpu-4x nodes are busy (one with 1 free GPU)
http_request POST "/api/v1/tasks" "{\"name\":\"e2e-bp-4gpu-a-${RUN_ID}\",\"gpu_count\":4,\"flavor\":\"gpu-4x\",\"priority\":2,\"run_duration_sec\":22}"
[ "${HTTP_STATUS}" = "201" ] || fail "4-GPU fill submit failed (${HTTP_STATUS}): ${HTTP_BODY}"
fill4_id="$(printf '%s' "${HTTP_BODY}" | json_get task_id)"
wait_for_condition 20 "4-GPU fill task RUNNING" check_task_status "${fill4_id}" "RUNNING"

# Queue a high-priority 4-GPU task to trigger drain reservation on bp1_node
http_request POST "/api/v1/tasks" "{\"name\":\"e2e-drain-4gpu-${RUN_ID}\",\"gpu_count\":4,\"flavor\":\"gpu-4x\",\"priority\":2,\"run_duration_sec\":5}"
[ "${HTTP_STATUS}" = "201" ] || fail "drain 4-GPU submit failed (${HTTP_STATUS}): ${HTTP_BODY}"
drain4_id="$(printf '%s' "${HTTP_BODY}" | json_get task_id)"
wait_for_condition 20 "drain 4-GPU task reserved a node" check_task_wait_reason_prefix "${drain4_id}" "DRAINING_RESERVED_NODE:"
drain_reason="$(curl -fsS "${BASE_URL}/api/v1/tasks/${drain4_id}" | json_get wait_reason)"

# Submit a low-priority 1-GPU task; drain reservation must prevent it from jumping onto bp1_node's 1 free GPU
http_request POST "/api/v1/tasks" "{\"name\":\"e2e-low-1gpu-${RUN_ID}\",\"gpu_count\":1,\"flavor\":\"gpu-4x\",\"priority\":0,\"run_duration_sec\":4}"
[ "${HTTP_STATUS}" = "201" ] || fail "low-priority 1-GPU submit failed (${HTTP_STATUS}): ${HTTP_BODY}"
low1_id="$(printf '%s' "${HTTP_BODY}" | json_get task_id)"
sleep 2
low1_detail="$(curl -fsS "${BASE_URL}/api/v1/tasks/${low1_id}")"
low1_status="$(printf '%s' "${low1_detail}" | json_get status)"
low1_wait="$(printf '%s' "${low1_detail}" | json_get wait_reason)"
[ "${low1_status}" = "QUEUED" ] || fail "drain reservation violated: low-priority 1-GPU task started early (${low1_status})"
log "    Drain reservation confirmed (${drain_reason}); low-priority 1-GPU task stayed QUEUED (${low1_wait})"

wait_for_condition 75 "binpack/drain tasks completed" check_task_status "${drain4_id}" "COMPLETED"
wait_for_condition 75 "low-priority 1-GPU task completed" check_task_status "${low1_id}" "COMPLETED"
wait_for_condition 45 "all 28 GPUs free after binpack/drain phase" check_all_nodes_ready_free
log "    All binpack and drain-reservation tasks completed and released GPUs"

# 5. Live node failover (node-a DOWN -> Attempt #1 EVICTED -> Attempt #2 rescheduled onto node-a-02 -> COMPLETED)
log "5/7 Testing live node-a failover (EVICTED Attempt #1 -> Attempt #2 on node-a-02 -> COMPLETED)..."
NODES_MUTATED_BY_E2E="true"
http_admin_request PATCH "/api/v1/admin/nodes/node-a-02/state" '{"state":"CORDONED"}'
[ "${HTTP_STATUS}" = "200" ] || fail "cordon node-a-02 failed (${HTTP_STATUS}): ${HTTP_BODY}"

http_request POST "/api/v1/tasks" "{\"name\":\"e2e-failover-${RUN_ID}\",\"gpu_count\":4,\"flavor\":\"gpu-4x\",\"priority\":2,\"run_duration_sec\":35}"
[ "${HTTP_STATUS}" = "201" ] || fail "failover task submit failed (${HTTP_STATUS}): ${HTTP_BODY}"
fo_id="$(printf '%s' "${HTTP_BODY}" | json_get task_id)"

wait_for_condition 25 "failover task RUNNING on node-a attempt 1" check_task_running_on_node_attempt "${fo_id}" "node-a" 1
wait_for_condition 25 "failover attempt 1 Pod Running in K8s" check_task_k8s_running "${fo_id}" 1

if [ "${CHECK_K8S}" = "true" ]; then
  fo_job1="$(curl -fsS "${BASE_URL}/api/v1/tasks/${fo_id}" | json_get attempts.0.job_name)"
  kubectl get job -n "${WORKLOAD_NAMESPACE}" "${fo_job1}" >/dev/null 2>&1 || fail "expected K8s Job ${fo_job1} in ${WORKLOAD_NAMESPACE}"
  kubectl get pods -n "${WORKLOAD_NAMESPACE}" -l "job-name=${fo_job1}" --no-headers | grep -q 'Running' || fail "expected Running Pod for ${fo_job1}"
  log "    Verified live K8s Job ${fo_job1} and Running Pod in ${WORKLOAD_NAMESPACE}"
fi

# Uncordon node-a-02 and confirm READY before marking node-a DOWN
http_admin_request PATCH "/api/v1/admin/nodes/node-a-02/state" '{"state":"READY"}'
[ "${HTTP_STATUS}" = "200" ] || fail "uncordon node-a-02 failed (${HTTP_STATUS}): ${HTTP_BODY}"
wait_for_condition 20 "node-a-02 READY before failover" check_node_state "node-a-02" "READY"

http_admin_request PATCH "/api/v1/admin/nodes/node-a/state" '{"state":"DOWN"}'
[ "${HTTP_STATUS}" = "200" ] || fail "mark node-a DOWN failed (${HTTP_STATUS}): ${HTTP_BODY}"

wait_for_condition 30 "failover Attempt #2 rescheduled onto node-a-02" check_task_running_on_node_attempt "${fo_id}" "node-a-02" 2
wait_for_condition 90 "failover task COMPLETED on Attempt #2" check_task_status "${fo_id}" "COMPLETED"

fo_detail="$(curl -fsS "${BASE_URL}/api/v1/tasks/${fo_id}")"
printf '%s' "${fo_detail}" | python3 -c '
import json, sys
d = json.load(sys.stdin)
atts = sorted(d.get("attempts", []), key=lambda a: a["attempt_no"])
assert len(atts) == 2, f"expected 2 attempts, got {len(atts)}"
assert atts[0]["attempt_no"] == 1 and atts[0]["node_id"] == "node-a" and atts[0]["status"] == "EVICTED", atts[0]
assert atts[1]["attempt_no"] == 2 and atts[1]["node_id"] == "node-a-02" and atts[1]["status"] == "COMPLETED", atts[1]
' || fail "unexpected failover attempt history: ${fo_detail}"
log "    Failover confirmed: Attempt #1 (node-a) EVICTED -> Attempt #2 (node-a-02) COMPLETED"

# 6. Recover node-a and verify cluster returns to clean 6 READY / 28 free GPUs
log "6/7 Recovering node-a to READY and verifying clean cluster convergence..."
http_admin_request PATCH "/api/v1/admin/nodes/node-a/state" '{"state":"READY"}'
[ "${HTTP_STATUS}" = "200" ] || fail "recover node-a failed (${HTTP_STATUS}): ${HTTP_BODY}"
wait_for_condition 45 "all 6 nodes READY with 28 free GPUs after recovery" check_all_nodes_ready_free
NODES_MUTATED_BY_E2E="false"

# 7. Final summary & metrics sanity check
log "7/7 Checking final cluster summary and Prometheus metrics..."
summary="$(curl -fsS "${BASE_URL}/api/v1/cluster/summary")"
printf '%s' "${summary}" | python3 -c '
import json, sys
s = json.load(sys.stdin)
assert s["total_nodes"] == 6 and s["ready_nodes"] == 6, s
assert s["total_gpus"] == 28 and s["allocated_gpus"] == 0 and s["free_gpus"] == 28, s
assert s["queued_tasks"] == 0 and s["running_tasks"] == 0, s
assert s["completed_tasks"] >= 6, s
' || fail "unexpected final cluster summary: ${summary}"

log "PASS: All E2E checks succeeded against ${BASE_URL}"
