#!/usr/bin/env bash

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

set -euo pipefail

# The dedicated job owns deployment, dependencies, timeout, and artifact retention.
# Never invoke this entry from the shared per-PR or Nightly runner.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${ROOT}/tests/python_client"

# Pytest imports -p plugins before adding test directories to sys.path.
export PYTHONPATH="${ROOT}/tests/python_client${PYTHONPATH:+:${PYTHONPATH}}"

# Match the repository log directory by default; preserve an Argo/caller path.
export DATA_INTEGRITY_DIAGNOSTICS_PATH="${DATA_INTEGRITY_DIAGNOSTICS_PATH:-${CI_LOG_PATH:-/tmp/ci_logs}/case-events.jsonl}"

# The independent Operator job exports the resolved image and passes a Proxy
# service address. Its 3.0 branch predates the system PK readiness fields.
# MILVUS_VERSION describes the Operator spec and can also be 3.0 on master.
configure_operator_pk_readiness() {
  local host='' release tag endpoint suffix
  while (( $# )); do
    case "$1" in
      --collect-only|--co) return 0 ;;
      --host) host="${2:-}" ;;
      --host=*) host="${1#*=}" ;;
      --uri|--uri=*) return 0 ;;
    esac
    shift
  done
  [[ -n "${MILVUS_NAMESPACE:-}" && -n "${MILVUS_IMAGE:-}" ]] || return 0
  suffix="-milvus.${MILVUS_NAMESPACE}.svc.cluster.local"
  release="${host%"${suffix}"}"
  [[ "$release" != "$host" && "$release" =~ ^[a-z0-9][a-z0-9-]*$ ]] || return 0
  tag="${MILVUS_IMAGE##*:}"
  if [[ -z "${MILVUS_EXPECTED_PK_POLICY+x}" ]]; then
    if [[ "$tag" =~ ^v?3\.0(\.[0-9]+|-[0-9]{8}-[a-fA-F0-9]+)?$ ]]; then
      export MILVUS_EXPECTED_PK_POLICY=sorted
    else
      export MILVUS_EXPECTED_PK_POLICY=either
    fi
  fi
  case "$MILVUS_EXPECTED_PK_POLICY" in
    sorted|none) return 0 ;;
    either|pk_indexed) ;;
    *) echo "Invalid MILVUS_EXPECTED_PK_POLICY" >&2; return 1 ;;
  esac
  [[ -z "${MILVUS_MIXCOORD_MANAGEMENT_URI:-}" ]] || return 0
  # There is no MixCoord Service. Never send a config request to Proxy or
  # select an arbitrary coordinator during a rollout.
  endpoint="$(kubectl --request-timeout=10s -n "${MILVUS_NAMESPACE}" get pods \
    -l "app.kubernetes.io/instance=${release},app.kubernetes.io/component=mixcoord" -o json |
    jq -er '[.items[] | select(.metadata.deletionTimestamp == null and
      any(.status.conditions[]?; .type == "Ready" and .status == "True")) | .status.podIP | select(. != null and . != "")]
      | if length == 1 then .[0] else error("expected one ready MixCoord pod") end')"
  if [[ "$endpoint" == *:* ]]; then endpoint="[$endpoint]"; fi
  export MILVUS_MIXCOORD_MANAGEMENT_URI="http://${endpoint}:9091"
}
configure_operator_pk_readiness "$@"

# Preserve caller connection options and filters; keep workload selection serial.
exec pytest "$@" \
  -p common.data_integrity_diagnostics \
  --log-cli-level=INFO \
  -n 0 \
  --tags L3 \
  --run-compaction-integrity-serial \
  -m compaction_data_integrity_serial \
  milvus_client/test_milvus_client_data_integrity.py::TestMilvusClientCompactionDataIntegrity \
  milvus_client/test_milvus_client_continuous_data_integrity.py::TestMilvusClientContinuousStreamingDataIntegrity
