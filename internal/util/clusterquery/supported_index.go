// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clusterquery

import (
	"strings"

	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
)

// IsClusterSupportedVectorIndexType checks Knowhere's authoritative `feature::KNN`
// capability bit via vecindexmgr so DataCoord, StreamingNode, QueryNode, and pruning
// exclude exact 100%-recall KNN indexes (and empty index_type) while admitting all
// ANN indexes by default.
func IsClusterSupportedVectorIndexType(indexType string) bool {
	upper := strings.ToUpper(strings.TrimSpace(indexType))
	if upper == "" {
		return false
	}
	if vecindexmgr.GetVecIndexMgrInstance().IsFlatVecIndex(upper) {
		return false
	}
	// Coordinator and StreamingNode run CPU builds where CUDA exact-KNN indexes
	// are absent from Knowhere's compiled IndexFactory feature map.
	switch upper {
	case "GPU_FAISS_FLAT", "GPU_BRUTE_FORCE", "GPU_CUVS_BRUTE_FORCE":
		return false
	}
	return true
}
