// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	rows, field     int64
	presence        []byte
	boundaries, ids []int64
}

func flattenClusterSearchHints(h *clusteringpb.SegmentSearchHints, nq int64) flatClusterSearchHints {
	count, ok := clusterquery.Count(h, nq)
	if !ok {
		return flatClusterSearchHints{}
	}
	integers := make([]int64, int(nq)+1+count)
	out := flatClusterSearchHints{rows: h.GetNumRows(), field: h.GetFieldId(), presence: make([]byte, nq), boundaries: integers[:nq+1], ids: integers[nq+1:]}
	cursor := 0
	for q, hint := range h.GetQueries() {
		if hint.GetPresent() {
			out.presence[q] = 1
			cursor += copy(out.ids[cursor:], hint.GetClusterIds())
		}
		out.boundaries[q+1] = int64(cursor)
	}
	return out
}

// ForClusterScope returns a borrowed request copy when this segment cannot use
// its optional hints. Other parallel segment searches keep their own hints.
func (req *SearchRequest) ForClusterScope(segment, fieldID, groupID, rows int64) *SearchRequest {
	hint := req.clusterHints[segment]
	if hint == nil {
		return req
	}
	if fieldID == req.searchFieldID && groupID > 0 && groupID == hint.GetClusterGroupId() && hint.GetFieldId() == fieldID && hint.GetNumRows() == rows {
		return req
	}
	ordinary := *req
	ordinary.clusterHints = nil
	return &ordinary
}
