#!/bin/sh
set -eu

KWOK_SERVER="${KWOK_SERVER:-http://kwok:8080}"
KUBECONFIG_OUT="${KUBECONFIG_OUT:-/kubeconfig/config}"
NODES_MANIFEST="${NODES_MANIFEST:-/etc/kwok/nodes-6x-default.yaml}"
TIMEOUT_SEC="${KWOK_INIT_TIMEOUT_SEC:-90}"

mkdir -p "$(dirname "${KUBECONFIG_OUT}")"
tmp_cfg="${KUBECONFIG_OUT}.tmp"
cat > "${tmp_cfg}" <<EOF
apiVersion: v1
kind: Config
clusters:
  - name: kwok
    cluster:
      server: ${KWOK_SERVER}
contexts:
  - name: kwok
    context:
      cluster: kwok
      user: kwok
current-context: kwok
users:
  - name: kwok
    user: {}
EOF
chmod 0644 "${tmp_cfg}"
mv "${tmp_cfg}" "${KUBECONFIG_OUT}"
export KUBECONFIG="${KUBECONFIG_OUT}"

echo "[kwok-init] Waiting for KWOK API server at ${KWOK_SERVER}..."
elapsed=0
until kubectl get --raw=/readyz >/dev/null 2>&1 && kubectl get serviceaccount default -n default >/dev/null 2>&1; do
  if [ "${elapsed}" -ge "${TIMEOUT_SEC}" ]; then
    echo "[kwok-init] ERROR: timed out waiting for KWOK API server after ${TIMEOUT_SEC}s" >&2
    exit 1
  fi
  sleep 1
  elapsed=$((elapsed + 1))
done

echo "[kwok-init] Ensuring namespaces miniacp-system and miniacp-workloads..."
for ns in miniacp-system miniacp-workloads; do
  kubectl create namespace "${ns}" --dry-run=client -o yaml | kubectl apply -f -
done

echo "[kwok-init] Applying virtual GPU nodes from ${NODES_MANIFEST}..."
kubectl apply -f "${NODES_MANIFEST}"

# Ensure status.capacity and status.allocatable (including nvidia.com/gpu) are set via the
# /status subresource so repeated runs and K8s 1.34+ servers never drop GPU capacity.
node_specs="$(awk '
  /^---/ {
    if (name != "" && gpu != "") {
      print name " " gpu
    }
    name = ""
    gpu = ""
    next
  }
  /^  name:[[:space:]]+/ {
    name = $2
    next
  }
  /nvidia\.com\/gpu:[[:space:]]+/ {
    val = $2
    gsub(/"/, "", val)
    gpu = val
    next
  }
  END {
    if (name != "" && gpu != "") {
      print name " " gpu
    }
  }
' "${NODES_MANIFEST}")"

echo "${node_specs}" | while read -r node_name gpu_count; do
  [ -n "${node_name}" ] || continue
  cur_gpu="$(kubectl get node "${node_name}" -o jsonpath='{.status.allocatable.nvidia\.com/gpu}' 2>/dev/null || true)"
  if [ "${cur_gpu}" != "${gpu_count}" ]; then
    echo "[kwok-init] Patching /status capacity & allocatable (${gpu_count} GPUs) on ${node_name}..."
    kubectl patch node "${node_name}" --subresource=status --type=merge -p \
      "{\"status\":{\"capacity\":{\"cpu\":\"32\",\"memory\":\"256Gi\",\"pods\":\"110\",\"nvidia.com/gpu\":\"${gpu_count}\"},\"allocatable\":{\"cpu\":\"32\",\"memory\":\"256Gi\",\"pods\":\"110\",\"nvidia.com/gpu\":\"${gpu_count}\"}}}"
  fi
done

echo "[kwok-init] Waiting for all virtual GPU nodes to reach Ready=True..."
kubectl wait --for=condition=Ready node -l miniacp.io/managed-gpu-node=true --timeout=60s

echo "[kwok-init] Virtual GPU cluster initialized:"
kubectl get nodes -l miniacp.io/managed-gpu-node=true -o custom-columns='NAME:.metadata.name,READY:.status.conditions[?(@.type=="Ready")].status,FLAVOR:.metadata.labels.miniacp\.io/flavor,GPU:.status.allocatable.nvidia\.com/gpu'
