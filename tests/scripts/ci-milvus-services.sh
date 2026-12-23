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

# Jenkins returns the release name with a trailing newline. Use the same
# Helm service prefix for client traffic and the separate MixCoord API.
release_name="${MILVUS_HELM_RELEASE_NAME//$'\n'/}"
MILVUS_SERVICE_NAME="${release_name}-milvus.${MILVUS_HELM_NAMESPACE}"
MILVUS_SERVICE_PORT="19530"
MINIO_SERVICE_NAME="${release_name}-minio.${MILVUS_HELM_NAMESPACE}"
if [[ "${MILVUS_CLUSTER_ENABLED}" == "true" && -z "${MILVUS_MIXCOORD_MANAGEMENT_URI:-}" ]]; then
  export MILVUS_MIXCOORD_MANAGEMENT_URI="http://${release_name}-milvus-mixcoord.${MILVUS_HELM_NAMESPACE}:9091"
fi
