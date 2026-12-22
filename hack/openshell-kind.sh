#!/usr/bin/env bash
# Kind cluster with the OpenShell gateway, for agent sandbox e2e tests.
#
# Usage: ./hack/openshell-kind.sh [up|verify|down]
#   up      Create the cluster (Calico CNI, agent-sandbox, OpenShell gateway),
#           register the gateway with a pinned openshell CLI, and create the
#           workspace with the client principal as a Workspace Admin.
#   verify  Start an HTTP server in a sandbox and fetch a page from it through
#           ForwardTcp (`openshell forward service`).
#   down    Delete the cluster and the local CLI state.
#
# After `up`, tests reach the gateway at https://127.0.0.1:$OPENSHELL_GATEWAY_PORT
# with the mTLS bundle in $STATE_DIR/config/openshell/gateways/$CLUSTER/mtls/.
# Run the CLI with XDG_CONFIG_HOME=$STATE_DIR/config and `-g $CLUSTER`.
#
# Kind's default CNI (kindnet) does not enforce NetworkPolicy, which OpenShell
# requires, so the cluster replaces it with Calico.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

CLUSTER="${OPENSHELL_KIND_CLUSTER:-ottoflow-openshell}"
GATEWAY_PORT="${OPENSHELL_GATEWAY_PORT:-18080}"
NODE_PORT=30080
NAMESPACE=openshell
WORKSPACE="${OPENSHELL_WORKSPACE_NAME:-ottoflow}"
STATE_DIR="${ROOT_DIR}/bin/openshell-kind/${CLUSTER}"

# Pinned versions. OpenShell v0.1.10 tests against agent-sandbox v1.0.3 and
# Calico v3.30.3.
KIND_NODE_IMAGE="kindest/node:v1.35.8@sha256:07b2536e30b803ed61d1677a79df6115f798ce64c80f9e22f6ed45afd09323c0"
CALICO_VERSION="v3.30.3"
AGENT_SANDBOX_VERSION="v1.0.3"
OPENSHELL_VERSION="0.1.10"
OPENSHELL_CHART="oci://quay.io/ai-openshell/charts/openshell"
SANDBOX_IMAGE="docker.io/library/python:3.14-slim@sha256:f57c4c23b985d95deea5bc5249e2f9c8a512b4cc9d5d3fd31900cbd2f5f0a604"

KCTX="kind-${CLUSTER}"
OPENSHELL="${ROOT_DIR}/bin/openshell-v${OPENSHELL_VERSION}"

kctl() { kubectl --context "${KCTX}" "$@"; }
oshell() { XDG_CONFIG_HOME="${STATE_DIR}/config" "${OPENSHELL}" -g "${CLUSTER}" "$@"; }

require() {
  for tool in "$@"; do
    command -v "${tool}" >/dev/null 2>&1 || { echo "error: ${tool} is not installed" >&2; exit 1; }
  done
}

install_cli() {
  [ -x "${OPENSHELL}" ] && return
  local asset sum
  case "$(uname -s)/$(uname -m)" in
    Darwin/arm64) asset=openshell-aarch64-apple-darwin.tar.gz
      sum=52ec0b11a183e69086d048c1dfd921a424e2c23617647d9df3e5938df3bf3caa ;;
    Linux/x86_64) asset=openshell-x86_64-unknown-linux-musl.tar.gz
      sum=2467a09d839bb9af43bf1d649d72e77e596578cbd8e567b6e55a0c504c222f5f ;;
    Linux/aarch64|Linux/arm64) asset=openshell-aarch64-unknown-linux-musl.tar.gz
      sum=a6ad4833ca22a077d844e8405eae4092b32c9ae1e53b1b2151d77374117ff4c0 ;;
    *) echo "error: no openshell v${OPENSHELL_VERSION} CLI for $(uname -s)/$(uname -m)" >&2; exit 1 ;;
  esac
  local tmp
  tmp="$(mktemp -d)"
  echo "Downloading openshell CLI v${OPENSHELL_VERSION}..."
  curl -fsSL -o "${tmp}/${asset}" \
    "https://github.com/ai-openshell/openshell/releases/download/v${OPENSHELL_VERSION}/${asset}"
  echo "${sum}  ${tmp}/${asset}" | shasum -a 256 -c - >/dev/null
  tar -xzf "${tmp}/${asset}" -C "${tmp}" openshell
  mkdir -p "$(dirname "${OPENSHELL}")"
  mv "${tmp}/openshell" "${OPENSHELL}"
  rm -rf "${tmp}"
}

create_cluster() {
  if kind get clusters 2>/dev/null | grep -qx "${CLUSTER}"; then
    echo "Kind cluster '${CLUSTER}' already exists"
    return
  fi
  echo "Creating kind cluster: ${CLUSTER}"
  # Nodes stay NotReady until Calico is installed, so don't wait here.
  kind create cluster --name "${CLUSTER}" --image "${KIND_NODE_IMAGE}" --wait 0s --config - <<EOF
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
networking:
  disableDefaultCNI: true
  podSubnet: 10.244.0.0/16
nodes:
  - role: control-plane
    extraPortMappings:
      - containerPort: ${NODE_PORT}
        hostPort: ${GATEWAY_PORT}
        listenAddress: 127.0.0.1
EOF
}

install_calico() {
  echo "Installing Calico ${CALICO_VERSION}..."
  curl -fsSL "https://raw.githubusercontent.com/projectcalico/calico/${CALICO_VERSION}/manifests/calico.yaml" \
    | sed 's@192.168.0.0/16@10.244.0.0/16@g' | kctl apply -f - >/dev/null
  kctl -n kube-system rollout status daemonset/calico-node --timeout=300s
  kctl -n kube-system rollout status deployment/calico-kube-controllers --timeout=300s
  kctl wait nodes --all --for=condition=Ready --timeout=120s
}

install_agent_sandbox() {
  echo "Installing agent-sandbox ${AGENT_SANDBOX_VERSION}..."
  kctl apply -f "https://github.com/kubernetes-sigs/agent-sandbox/releases/download/${AGENT_SANDBOX_VERSION}/sandbox.yaml" >/dev/null
  # `kubectl wait` errors out while the new CRD has no status conditions yet.
  for _ in $(seq 1 60); do
    [ "$(kctl get crd sandboxes.agents.x-k8s.io \
      -o 'jsonpath={.status.conditions[?(@.type=="Established")].status}' 2>/dev/null)" = "True" ] && break
    sleep 2
  done
  kctl -n agent-sandbox-system rollout status deployment/agent-sandbox-controller --timeout=300s
}

install_openshell() {
  echo "Installing OpenShell gateway ${OPENSHELL_VERSION}..."
  helm --kube-context "${KCTX}" upgrade --install openshell "${OPENSHELL_CHART}" \
    --version "${OPENSHELL_VERSION}" \
    --namespace "${NAMESPACE}" --create-namespace \
    --set server.telemetryEnabled=false \
    --set service.type=NodePort \
    --set service.nodePort="${NODE_PORT}" \
    --wait --timeout 10m
  kctl -n "${NAMESPACE}" rollout status statefulset/openshell --timeout=300s
}

register_gateway() {
  local mtls="${STATE_DIR}/config/openshell/gateways/${CLUSTER}/mtls"
  XDG_CONFIG_HOME="${STATE_DIR}/config" "${OPENSHELL}" gateway add \
    "https://127.0.0.1:${GATEWAY_PORT}" --local --name "${CLUSTER}" >/dev/null 2>&1 || true
  # Write the bundle after `gateway add --local`, which can copy in the bundle
  # of a package-managed gateway on this machine.
  mkdir -p "${mtls}"
  for key in ca.crt tls.crt tls.key; do
    kctl -n "${NAMESPACE}" get secret openshell-client-tls \
      -o "jsonpath={.data.${key//./\\.}}" | base64 -d > "${mtls}/${key}"
  done
  chmod 600 "${mtls}/tls.key"
  oshell status
}

create_workspace() {
  local subject
  subject="$(oshell whoami --output json | sed -n 's/.*"subject": *"\([^"]*\)".*/\1/p')"
  [ -n "${subject}" ] || { echo "error: could not read the client principal's subject" >&2; exit 1; }
  if ! oshell workspace get "${WORKSPACE}" >/dev/null 2>&1; then
    oshell workspace create --name "${WORKSPACE}"
  fi
  if ! oshell workspace member list --workspace "${WORKSPACE}" | grep -q "${subject}"; then
    oshell workspace member add --workspace "${WORKSPACE}" --subject "${subject}" --role admin
  fi
  oshell workspace member list --workspace "${WORKSPACE}"
}

up() {
  require kind kubectl helm docker curl shasum
  install_cli
  create_cluster
  install_calico
  install_agent_sandbox
  install_openshell
  register_gateway
  create_workspace
  echo "OpenShell gateway: https://127.0.0.1:${GATEWAY_PORT} (workspace ${WORKSPACE})"
}

SANDBOX_NAME=of-harness
FORWARD_PID=""

verify_cleanup() {
  if [ -n "${FORWARD_PID}" ]; then
    kill "${FORWARD_PID}" 2>/dev/null || true
    wait "${FORWARD_PID}" 2>/dev/null || true
  fi
  oshell sandbox delete --workspace "${WORKSPACE}" "${SANDBOX_NAME}" >/dev/null 2>&1 || true
}

verify() {
  local local_port=18081 body=""
  trap verify_cleanup EXIT
  verify_cleanup  # a sandbox left by an interrupted run

  echo "Creating sandbox ${SANDBOX_NAME} in workspace ${WORKSPACE}..."
  oshell sandbox create --workspace "${WORKSPACE}" --name "${SANDBOX_NAME}" \
    --from "${SANDBOX_IMAGE}" --detach \
    -- python3 -m http.server 8080 --bind 127.0.0.1

  echo "Forwarding 127.0.0.1:${local_port} to ${SANDBOX_NAME}:8080 through ForwardTcp..."
  oshell forward service "${SANDBOX_NAME}" --workspace "${WORKSPACE}" \
    --target-port 8080 --local "127.0.0.1:${local_port}" &
  FORWARD_PID=$!

  for _ in $(seq 1 60); do
    body="$(curl -fsS "http://127.0.0.1:${local_port}/" 2>/dev/null)" && break
    sleep 2
  done
  if ! grep -q "Directory listing" <<<"${body}"; then
    echo "FAIL: no HTTP response from the sandbox through ForwardTcp" >&2
    exit 1
  fi
  grep "<title>" <<<"${body}"
  echo "PASS: sandbox answered an HTTP request through ForwardTcp"
}

down() {
  kind delete cluster --name "${CLUSTER}"
  rm -rf "${STATE_DIR}"
}

case "${1:-up}" in
  up) up ;;
  verify) verify ;;
  down) down ;;
  *) echo "usage: $0 [up|verify|down]" >&2; exit 2 ;;
esac
