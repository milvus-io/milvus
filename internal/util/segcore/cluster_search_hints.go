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
	rows, field int64
	presence    []byte // 3-state Mode byte per query: 0=UNCONSTRAINED_FALLBACK, 1=PRUNED_EMPTY, 2=CLUSTER_LIST
	boundaries  []int64
	ids         []int32
	totalMCCC   []int64
	budgetK     []int64
	minimalK    []int32
}

func flattenClusterSearchHints(h *clusteringpb.VectorSegmentSearchHints, nq int64) flatClusterSearchHints {
	count, ok := clusterquery.Count(h, nq)
	if !ok {
		return flatClusterSearchHints{}
	}
	out := flatClusterSearchHints{
		rows:       h.GetNumRows(),
		field:      h.GetFieldId(),
		presence:   make([]byte, nq),
		boundaries: make([]int64, int(nq)+1),
		ids:        make([]int32, count),
		totalMCCC:  make([]int64, nq),
		budgetK:    make([]int64, nq),
		minimalK:   make([]int32, nq),
	}
	cursor := 0
	for q, hint := range h.GetQueries() {
		mode := hint.GetMode()
		out.presence[q] = byte(mode)
		switch mode {
		case clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST:
			out.totalMCCC[q] = hint.GetTotalMccc()
			out.budgetK[q] = hint.GetBudgetK()
			out.minimalK[q] = hint.GetMinimalK()
			cursor += copy(out.ids[cursor:], hint.GetClusterIds())
		case clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK:
			out.minimalK[q] = hint.GetMinimalK()
		}
		out.boundaries[q+1] = int64(cursor)
	}
	return out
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
