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

package segcore

import (
	"github.com/milvus-io/milvus/internal/util/clusterquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

type flatClusterSearchHints struct {
	rows, field   int64
	nq            int64
	queryIndices  []uint32
	clusterCounts []uint32
	clusterIds    []int32
	topks         []int32
	searchBudgets []int32
}

// flattenClusterSearchHints validates and borrows the Sparse Active-Query CSR
// slices directly from the protobuf message with zero heap allocations.
func flattenClusterSearchHints(h *clusteringpb.VectorSegmentSearchHints, nq int64) flatClusterSearchHints {
	if _, ok := clusterquery.Count(h, nq); !ok {
		return flatClusterSearchHints{}
	}
	return flatClusterSearchHints{
		rows:          h.GetNumRows(),
		field:         h.GetFieldId(),
		nq:            nq,
		queryIndices:  h.GetQueryIndices(),
		clusterCounts: h.GetClusterCounts(),
		clusterIds:    h.GetClusterIds(),
		topks:         h.GetTopks(),
		searchBudgets: h.GetSearchBudgets(),
	}
}

// ForClusterScope returns a borrowed request copy when this segment cannot use
// its optional hints. Other parallel segment searches keep their own hints.
func (req *SearchRequest) ForClusterScope(segment, groupID, rows int64) *SearchRequest {
	hint := req.clusterHints[segment]
	if hint == nil {
		return req
	}
	if groupID > 0 && groupID == hint.GetClusterGroupId() && hint.GetFieldId() == req.searchFieldID && hint.GetNumRows() == rows {
		return req
	}
	ordinary := *req
	ordinary.clusterHints = nil
	return &ordinary
}
