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

SOURCE="${BASH_SOURCE[0]}"
while [ -h "$SOURCE" ]; do # resolve $SOURCE until the file is no longer a symlink
  DIR="$( cd -P "$( dirname "$SOURCE" )" && pwd )"
  SOURCE="$(readlink "$SOURCE")"
  [[ $SOURCE != /* ]] && SOURCE="$DIR/$SOURCE" # if $SOURCE was a relative symlink, we need to resolve it relative to the path where the symlink file was located
done
ROOT="$( cd -P "$( dirname "$SOURCE" )/../.." && pwd )"

# Exit immediately for non zero status
set -e
# Check unset variables
set -u
# Print commands
set -x



MILVUS_HELM_RELEASE_NAME="${MILVUS_HELM_RELEASE_NAME:-milvus-testing}"
MILVUS_CLUSTER_ENABLED="${MILVUS_CLUSTER_ENABLED:-false}"
MILVUS_HELM_NAMESPACE="${MILVUS_HELM_NAMESPACE:-default}"
PARALLEL_NUM="${PARALLEL_NUM:-6}"
# Use service name instead of IP to test
MILVUS_SERVICE_NAME=$(echo "${MILVUS_HELM_RELEASE_NAME}-milvus.${MILVUS_HELM_NAMESPACE}" | tr -d '\n')
MILVUS_SERVICE_PORT="19530"
# Minio service name
MINIO_SERVICE_NAME=$(echo "${MILVUS_HELM_RELEASE_NAME}-minio.${MILVUS_HELM_NAMESPACE}" | tr -d '\n')


# The distributed Nightly already deploys two Proxy replicas. Pass their
# direct addresses to the ClusterOnly running-request test.
if [[ "${MILVUS_DISCOVER_RUNNING_REQUEST_PROXIES:-false}" == "true" ]]; then
    proxy_selector="app.kubernetes.io/instance=${MILVUS_HELM_RELEASE_NAME},component=proxy"
    kubectl -n "${MILVUS_HELM_NAMESPACE}" wait --for=condition=Ready pod -l "${proxy_selector}" --timeout=120s
    proxy_ips=$(kubectl -n "${MILVUS_HELM_NAMESPACE}" get pod -l "${proxy_selector}" -o jsonpath='{.items[*].status.podIP}')
    read -r proxy_a proxy_b extra_proxy <<< "${proxy_ips}"
    if [[ -z "${proxy_a}" || -z "${proxy_b}" || -n "${extra_proxy}" || "${proxy_a}" == "${proxy_b}" ]]; then
        echo "Expected two distinct Proxy Pod addresses, got: ${proxy_ips}" >&2
        exit 1
    fi
    export MILVUS_RUNNING_REQUEST_PROXY_URIS="http://${proxy_a}:${MILVUS_SERVICE_PORT} http://${proxy_b}:${MILVUS_SERVICE_PORT}"
fi

# Shellcheck source=ci-util.sh
source "${ROOT}/tests/scripts/ci-util.sh"

activate_pytest_python_env

cd ${ROOT}/tests/python_client

# Print python3 version
python3 -V

# Pytest will try to get ${CI_LOG_PATH} from environment variables first,then use default path
export CI_LOG_PATH=/tmp/ci_logs/test

if [ ! -d "${CI_LOG_PATH}" ]; then
  # Create dir for ci log path when it does not exist
  mkdir -p ${CI_LOG_PATH}
fi

# skip pip install when DISABLE_PIP_INSTALL is set
if [ "${DISABLE_PIP_INSTALL:-}" = "" ]; then
    echo "prepare e2e test"  
    install_pytest_requirements  
fi


# Pytest is not able to have both --timeout & --workers, so do not add --timeout or --workers in the shell script
if [[ -n "${TEST_TIMEOUT:-}" ]]; then
  
  timeout  "${TEST_TIMEOUT}" pytest --host ${MILVUS_SERVICE_NAME} --port ${MILVUS_SERVICE_PORT} --minio_host ${MINIO_SERVICE_NAME} ${@:-}
else
  pytest --host ${MILVUS_SERVICE_NAME} --port ${MILVUS_SERVICE_PORT} --minio_host ${MINIO_SERVICE_NAME} ${@:-}
fi
