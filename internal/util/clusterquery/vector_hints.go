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
	"math"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

// Count validates the whole optional batch against the 3-state Mode contract.
// Invalid data falls back cleanly to ordinary search, never manufacturing a false empty result.
func Count(h *clusteringpb.VectorSegmentSearchHints, nq int64) (int, bool) {
	if h == nil || h.GetSnapshotVersion() <= 0 || h.GetClusterGroupId() <= 0 ||
		h.GetFieldId() <= 0 || h.GetNumRows() <= 0 ||
		nq <= 0 || nq >= math.MaxInt || int64(len(h.GetQueries())) != nq {
		return 0, false
	}
	total := 0
	for _, q := range h.GetQueries() {
		mode := q.GetMode()
		ids := q.GetClusterIds()
		switch mode {
		case clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK,
			clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY:
			if len(ids) != 0 {
				return 0, false
			}
		case clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST:
			if len(ids) == 0 {
				return 0, false
			}
			for _, id := range ids {
				if id <= 0 || id == math.MaxInt32 || total == math.MaxInt-int(nq)-1 {
					return 0, false
				}
				total++
			}
		default:
			return 0, false
		}
	}
	return total, true
}

func SameBinding(a, b *clusteringpb.VectorSegmentSearchHints) bool {
	return a.GetSnapshotVersion() == b.GetSnapshotVersion() &&
		a.GetClusterGroupId() == b.GetClusterGroupId() &&
		a.GetFieldId() == b.GetFieldId() &&
		a.GetNumRows() == b.GetNumRows()
}

func Empty(h *clusteringpb.VectorSegmentSearchHints, nq int64) bool {
	if _, ok := Count(h, nq); !ok {
		return false
	}
	for _, q := range h.GetQueries() {
		if q.GetMode() != clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY {
			return false
		}
	}
	return true
}

// Compatible checks without allocating a combined NQ-sized payload. A missing
// segment hint is ordinary search and can coexist with a valid hinted request.
func Compatible(batches []map[int64]*clusteringpb.VectorSegmentSearchHints, nqs []int64) bool {
	if len(batches) != len(nqs) {
		return false
	}
	bindings := make(map[int64]*clusteringpb.VectorSegmentSearchHints)
	for i, batch := range batches {
		for id, h := range batch {
			if id <= 0 {
				return false
			}
			if _, valid := Count(h, nqs[i]); !valid {
				return false
			}
			if old := bindings[id]; old != nil && !SameBinding(old, h) {
				return false
			}
			bindings[id] = h
		}
	}
	return true
}

// Concat preserves original query positions and owns its protobuf payloads.
// Unhinted sub-requests receive HINT_MODE_UNCONSTRAINED_FALLBACK slots.
func Concat(batches []map[int64]*clusteringpb.VectorSegmentSearchHints, nqs []int64) map[int64]*clusteringpb.VectorSegmentSearchHints {
	if !Compatible(batches, nqs) {
		return nil
	}
	var nq int64
	for _, n := range nqs {
		if n <= 0 || n > math.MaxInt-nq {
			return nil
		}
		nq += n
	}
	out := make(map[int64]*clusteringpb.VectorSegmentSearchHints)
	var offset int64
	for i, batch := range batches {
		for id, h := range batch {
			dst := out[id]
			if dst == nil {
				queries := make([]*clusteringpb.VectorQueryClusterHint, nq)
				for k := range queries {
					queries[k] = &clusteringpb.VectorQueryClusterHint{
						Mode: clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK,
					}
				}
				dst = &clusteringpb.VectorSegmentSearchHints{
					SnapshotVersion: h.GetSnapshotVersion(),
					ClusterGroupId:  h.GetClusterGroupId(),
					FieldId:         h.GetFieldId(),
					NumRows:         h.GetNumRows(),
					Queries:         queries,
				}
				out[id] = dst
			}
			for q, hint := range h.GetQueries() {
				if hint != nil {
					dst.Queries[int(offset)+q] = proto.Clone(hint).(*clusteringpb.VectorQueryClusterHint)
				}
			}
		}
		offset += nqs[i]
	}
	return out
}
