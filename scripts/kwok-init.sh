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
  if ! kubectl get namespace "${ns}" >/dev/null 2>&1; then
    kubectl create namespace "${ns}"
  fi
done

echo "[kwok-init] Ensuring virtual GPU nodes from ${NODES_MANIFEST} without overwriting live taints..."
split_dir="/tmp/kwok-init-nodes"
rm -rf "${split_dir}"
mkdir -p "${split_dir}"
awk -v outdir="${split_dir}" '
  BEGIN { doc = 0 }
  /^---[[:space:]]*$/ { doc++; next }
  {
    file = sprintf("%s/doc-%02d.yaml", outdir, doc)
    print > file
  }
' "${NODES_MANIFEST}"

for doc_file in "${split_dir}"/doc-*.yaml; do
  [ -f "${doc_file}" ] || continue
  node_name="$(awk '/^  name:[[:space:]]+/ { print $2; exit }' "${doc_file}")"
  gpu_count="$(awk '/nvidia\.com\/gpu:[[:space:]]+/ { val = $2; gsub(/"/, "", val); print val; exit }' "${doc_file}")"
  [ -n "${node_name}" ] || continue

  if ! kubectl get node "${node_name}" >/dev/null 2>&1; then
    echo "[kwok-init] Creating virtual GPU node ${node_name}..."
    kubectl create -f "${doc_file}"
  else
    echo "[kwok-init] Node ${node_name} already exists; preserving live taints and unschedulable state"
  fi

  cur_gpu="$(kubectl get node "${node_name}" -o jsonpath='{.status.allocatable.nvidia\.com/gpu}' 2>/dev/null || true)"
  if [ "${cur_gpu}" != "${gpu_count}" ]; then
    echo "[kwok-init] Patching /status capacity & allocatable (${gpu_count} GPUs) on ${node_name}..."
    kubectl patch node "${node_name}" --subresource=status --type=merge -p \
      "{\"status\":{\"capacity\":{\"cpu\":\"32\",\"memory\":\"256Gi\",\"pods\":\"110\",\"nvidia.com/gpu\":\"${gpu_count}\"},\"allocatable\":{\"cpu\":\"32\",\"memory\":\"256Gi\",\"pods\":\"110\",\"nvidia.com/gpu\":\"${gpu_count}\"}}}"
  fi
done

echo "[kwok-init] Waiting for non-DOWN virtual GPU nodes to reach Ready=True..."
for doc_file in "${split_dir}"/doc-*.yaml; do
  [ -f "${doc_file}" ] || continue
  node_name="$(awk '/^  name:[[:space:]]+/ { print $2; exit }' "${doc_file}")"
  [ -n "${node_name}" ] || continue
  admin_state="$(kubectl get node "${node_name}" -o jsonpath='{.metadata.annotations.miniacp\.io/node-state}' 2>/dev/null || true)"
  if [ "${admin_state}" = "down" ]; then
    echo "[kwok-init] Skipping Ready wait on ${node_name} (annotated miniacp.io/node-state=down)"
    continue
  fi
  kubectl wait --for=condition=Ready "node/${node_name}" --timeout=60s
done

echo "[kwok-init] Virtual GPU cluster initialized:"
kubectl get nodes -l miniacp.io/managed-gpu-node=true -o custom-columns='NAME:.metadata.name,READY:.status.conditions[?(@.type=="Ready")].status,FLAVOR:.metadata.labels.miniacp\.io/flavor,GPU:.status.allocatable.nvidia\.com/gpu'
