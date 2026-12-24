#!/bin/bash

# Licensed to the LF AI & Data foundation under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


# Exit immediately for non zero status
set -e

# Print commands
set -x

MILVUS_HELM_RELEASE_NAME="${MILVUS_HELM_RELEASE_NAME:-milvus-testing}"
MILVUS_CLUSTER_ENABLED="${MILVUS_CLUSTER_ENABLED:-false}"
MILVUS_HELM_NAMESPACE="${MILVUS_HELM_NAMESPACE:-default}"
PARALLEL_NUM="${PARALLEL_NUM:-6}"
MILVUS_CLIENT="${MILVUS_CLIENT:-pymilvus}"

SOURCE="${BASH_SOURCE[0]}"
while [ -h "$SOURCE" ]; do # resolve $SOURCE until the file is no longer a symlink
  DIR="$( cd -P "$( dirname "$SOURCE" )" && pwd )"
  SOURCE="$(readlink "$SOURCE")"
  [[ $SOURCE != /* ]] && SOURCE="$DIR/$SOURCE" # if $SOURCE was a relative symlink, we need to resolve it relative to the path where the symlink file was located
done
ROOT="$( cd -P "$( dirname "$SOURCE" )/../.." && pwd )"

if [[ "${TEST_ENV:-}" =~ ^kind*  ]]; then
  if [[ "${MILVUS_CLUSTER_ENABLED}" == "false" ]]; then
    MILVUS_LABELS="app.kubernetes.io/instance=${MILVUS_HELM_RELEASE_NAME},component=standalone"
  else
    MILVUS_LABELS="app.kubernetes.io/instance=${MILVUS_HELM_RELEASE_NAME},component=proxy"
  fi

  # pytest runs on the Docker kind network. Bind only to its bridge
  # gateway (Docker Desktop forwards host.docker.internal to loopback).
  forward_pids=()
  forward_log=
  cleanup_forwards() {
    local pid
    for pid in "${forward_pids[@]}"; do
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    done
    if [[ -n "${forward_log:-}" ]]; then
      unlink "$forward_log"
    fi
  }
  forward_service() {
    local labels=$1 remote=$2 service bind pid attempt
    service=$(kubectl get service --namespace "$MILVUS_HELM_NAMESPACE" -l "$labels" -o jsonpath='{.items[0].metadata.name}')
    [[ -n "$service" ]] || { echo "No service for $labels" >&2; return 1; }
    if [[ $(uname -s) == Darwin ]]; then
      bind=127.0.0.1
      forward_host=host.docker.internal
    else
      bind=$(docker network inspect kind --format '{{range .IPAM.Config}}{{println .Gateway}}{{end}}' | awk '/^[0-9.]+$/ {print; exit}')
      [[ -n "$bind" && "$bind" != "0.0.0.0" ]] || { echo "Missing kind network gateway" >&2; return 1; }
      forward_host=$bind
    fi
    if [[ -z "${forward_log:-}" ]]; then
      forward_log=$(mktemp)
      trap cleanup_forwards EXIT
    fi
    # Let kubectl allocate a free port. Wait for the listener before
    # passing its address to docker compose.
    : > "$forward_log"
    kubectl --namespace "$MILVUS_HELM_NAMESPACE" port-forward --address "$bind" "service/$service" ":$remote" >"$forward_log" 2>&1 &
    pid=$!
    forward_pids+=("$pid")
    for ((attempt=0; attempt<100; attempt++)); do
      kill -0 "$pid" 2>/dev/null || break
      forward_port=$(sed -nE 's/^Forwarding from [^:]+:([0-9]+) -> .*/\1/p' "$forward_log" | head -1)
      if [[ -n "$forward_port" ]]; then return 0; fi
      sleep 0.1
    done
    cat "$forward_log" >&2
    echo "Failed to forward $service:$remote to the pytest network" >&2
    return 1
  }

  SERVICE_TYPE=$(kubectl get service --namespace "${MILVUS_HELM_NAMESPACE}" -l "${MILVUS_LABELS}" -o jsonpath='{.items[0].spec.type}')

  if [[ "${SERVICE_TYPE}" == "LoadBalancer" ]]; then
    MILVUS_SERVICE_IP=$(kubectl get service --namespace "${MILVUS_HELM_NAMESPACE}" -l "${MILVUS_LABELS}" -o jsonpath='{.items[0].status.loadBalancer.ingress[0].ip}')
    MILVUS_SERVICE_PORT=$(kubectl get service --namespace "${MILVUS_HELM_NAMESPACE}" -l "${MILVUS_LABELS}" -o jsonpath='{.items[0].spec.ports[0].port}')
  elif [[ "${SERVICE_TYPE}" == "NodePort" ]]; then
    MILVUS_SERVICE_IP=$(kubectl get nodes --namespace "${MILVUS_HELM_NAMESPACE}" -o jsonpath='{.items[0].status.addresses[0].address}')
    MILVUS_SERVICE_PORT=$(kubectl get service --namespace "${MILVUS_HELM_NAMESPACE}" -l "${MILVUS_LABELS}" -o jsonpath='{.items[0].spec.ports[0].nodePort}')
  else
    #[remove-kind] use service ip when disable kind to run ci test
    if [[ -n "${DISABLE_KIND:-}" ]]; then
      MILVUS_SERVICE_IP=$(kubectl get service --namespace "${MILVUS_HELM_NAMESPACE}" -l "${MILVUS_LABELS}" -o jsonpath='{.items[0].spec.clusterIP}')
      MILVUS_SERVICE_PORT=$(kubectl get service --namespace "${MILVUS_HELM_NAMESPACE}" -l "${MILVUS_LABELS}" -o jsonpath='{.items[0].spec.ports[0].port}')
    else
      forward_service "$MILVUS_LABELS" 19530
      MILVUS_SERVICE_IP=$forward_host
      MILVUS_SERVICE_PORT=$forward_port
      if [[ -z "${MILVUS_MANAGEMENT_URI:-}" ]]; then
        forward_service "$MILVUS_LABELS" 9091
        export MILVUS_MANAGEMENT_URI="http://$forward_host:$forward_port"
      fi
    fi
  fi
  # gRPC and management ports are mapped independently. The MixCoord
  # service can have a different type from the Proxy service.
  node_management_uri() {
    local port node
    port=$(kubectl get service --namespace "${MILVUS_HELM_NAMESPACE}" -l "$1" \
      -o jsonpath='{.items[0].spec.ports[?(@.port==9091)].nodePort}' 2>/dev/null) || return 0
    [[ -n "${port}" ]] || return 0
    if [[ "${SERVICE_TYPE}" == "NodePort" ]]; then
      node="${MILVUS_SERVICE_IP}"
    else
      node=$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[0].address}') || return 0
    fi
    if [[ -n "${node}" ]]; then
      printf 'http://%s:%s' "${node}" "${port}"
    fi
  }
  if [[ "${SERVICE_TYPE}" == "NodePort" && -z "${MILVUS_MANAGEMENT_URI:-}" ]]; then
    MILVUS_MANAGEMENT_URI=$(node_management_uri "${MILVUS_LABELS}")
    if [[ -z "$MILVUS_MANAGEMENT_URI" ]]; then
      forward_service "$MILVUS_LABELS" 9091
      MILVUS_MANAGEMENT_URI="http://$forward_host:$forward_port"
    fi
    export MILVUS_MANAGEMENT_URI
  fi
  if [[ "${MILVUS_CLUSTER_ENABLED}" == "true" && -z "${MILVUS_MIXCOORD_MANAGEMENT_URI:-}" ]]; then
    mix_labels="app.kubernetes.io/instance=${MILVUS_HELM_RELEASE_NAME},component=mixcoord"
    if [[ -n "${DISABLE_KIND:-}" ]]; then
      mix_ip=$(kubectl get service --namespace "$MILVUS_HELM_NAMESPACE" -l "$mix_labels" -o jsonpath='{.items[0].spec.clusterIP}')
      [[ -n "$mix_ip" && "$mix_ip" != None ]] || { echo "Missing MixCoord ClusterIP" >&2; exit 1; }
      if [[ "$mix_ip" == *:* ]]; then mix_ip="[$mix_ip]"; fi
      MILVUS_MIXCOORD_MANAGEMENT_URI="http://$mix_ip:9091"
    else
      MILVUS_MIXCOORD_MANAGEMENT_URI=$(node_management_uri "$mix_labels")
      if [[ -z "$MILVUS_MIXCOORD_MANAGEMENT_URI" ]]; then
        forward_service "$mix_labels" 9091
        MILVUS_MIXCOORD_MANAGEMENT_URI="http://$forward_host:$forward_port"
      fi
    fi
    export MILVUS_MIXCOORD_MANAGEMENT_URI
  fi
fi



  pushd "${ROOT}/tests/docker"
    if [[ "${TEST_ENV:-}" =~ ^kind && -z "${DISABLE_KIND:-}" ]]; then
      export PRE_EXIST_NETWORK="true"
      export PYTEST_NETWORK="kind"
    fi

    export MILVUS_SERVICE_IP="${MILVUS_SERVICE_IP:-127.0.0.1}"
    export MILVUS_SERVICE_PORT="${MILVUS_SERVICE_PORT:-19530}"

  if [[ "${MANUAL:-}" == "true" ]]; then
    docker compose up -d
    # Keep the listeners alive until the manual session ends.
    echo "Running cluster(s) in manual mode. Press any key to shutdown and exit..."
    read -rsn1
  else
    if [[ "${MILVUS_CLIENT}" == "pymilvus" ]]; then
      # Better to run pytest under pytest workspace
      export MILVUS_PYTEST_WORKSPACE="/milvus/tests/python_client"
      docker compose run --rm pytest /bin/bash -c "pytest -n ${PARALLEL_NUM} --host ${MILVUS_SERVICE_IP} --port ${MILVUS_SERVICE_PORT} ${@:-}"
    fi
  fi
  popd
