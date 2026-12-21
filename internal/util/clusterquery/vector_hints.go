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
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

// Count validates the Sparse Active-Query CSR batch contract:
//   - nq > 0 && h.Nq == uint32(nq)
//   - query_indices strictly ascending in [0, nq), len == M <= nq (omitted slots are PRUNED_EMPTY)
//   - len(cluster_counts) == M (0 = UNCONSTRAINED_FALLBACK; > 0 = CLUSTER_LIST count)
//   - len(cluster_ids) == sum(cluster_counts), every ID in [1, MaxInt32)
//   - len(topks) == 0 || len(topks) == M, every topk >= 0
//   - len(search_budgets) == 0 || len(search_budgets) == M, every budget >= 0
//
// Invalid data falls back cleanly to ordinary search, never manufacturing a false empty result.
func Count(h *clusteringpb.VectorSegmentSearchHints, nq int64) (int, bool) {
	if h == nil || h.GetSnapshotVersion() <= 0 || h.GetClusterGroupId() <= 0 ||
		h.GetFieldId() <= 0 || h.GetNumRows() <= 0 ||
		nq <= 0 || nq > math.MaxUint32 || nq >= math.MaxInt || int64(h.GetNq()) != nq {
		return 0, false
	}
	qIdx := h.GetQueryIndices()
	counts := h.GetClusterCounts()
	cids := h.GetClusterIds()
	topks := h.GetTopks()
	budgets := h.GetSearchBudgets()

	m := len(qIdx)
	if int64(m) > nq || len(counts) != m ||
		(len(topks) != 0 && len(topks) != m) ||
		(len(budgets) != 0 && len(budgets) != m) {
		return 0, false
	}
	total := 0
	for i := 0; i < m; i++ {
		qi := qIdx[i]
		if int64(qi) >= nq || (i > 0 && qi <= qIdx[i-1]) {
			return 0, false
		}
		c := counts[i]
		if int64(c) > int64(len(cids)-total) || total > math.MaxInt-int(nq)-1-int(c) {
			return 0, false
		}
		total += int(c)
	}
	if total != len(cids) {
		return 0, false
	}
	for _, id := range cids {
		if id <= 0 || id == math.MaxInt32 {
			return 0, false
		}
	}
	for _, tk := range topks {
		if tk < 0 {
			return 0, false
		}
	}
	for _, bg := range budgets {
		if bg < 0 {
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
	return len(h.GetQueryIndices()) == 0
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

// Concat preserves original query positions and per-query (topk, search_budget)
// via offset-shifted Sparse Active-Query CSR concatenation with zero max-inflation.
// Unhinted sub-requests receive UNCONSTRAINED_FALLBACK slots (cluster_count == 0,
// topk == 0, search_budget == 0) without degrading hinted sibling queries.
func Concat(batches []map[int64]*clusteringpb.VectorSegmentSearchHints, nqs []int64) map[int64]*clusteringpb.VectorSegmentSearchHints {
	if !Compatible(batches, nqs) {
		return nil
	}
	var totalNQ int64
	for _, n := range nqs {
		if n <= 0 || n > math.MaxUint32-totalNQ || n > math.MaxInt-totalNQ {
			return nil
		}
		totalNQ += n
	}
	type segPlan struct {
		proto       *clusteringpb.VectorSegmentSearchHints
		activeSlots int
		totalCIDs   int
		needTopks   bool
		needBudgets bool
	}
	plans := make(map[int64]*segPlan)
	for _, batch := range batches {
		for id, h := range batch {
			if plans[id] == nil {
				plans[id] = &segPlan{proto: h}
			}
		}
	}
	if len(plans) == 0 {
		return make(map[int64]*clusteringpb.VectorSegmentSearchHints)
	}
	for id, p := range plans {
		for i, batch := range batches {
			h := batch[id]
			if h == nil {
				p.activeSlots += int(nqs[i])
				continue
			}
			p.activeSlots += len(h.GetQueryIndices())
			p.totalCIDs += len(h.GetClusterIds())
			if len(h.GetTopks()) > 0 {
				p.needTopks = true
			}
			if len(h.GetSearchBudgets()) > 0 {
				p.needBudgets = true
			}
		}
	}

	out := make(map[int64]*clusteringpb.VectorSegmentSearchHints, len(plans))
	for id, p := range plans {
		dst := &clusteringpb.VectorSegmentSearchHints{
			SnapshotVersion: p.proto.GetSnapshotVersion(),
			ClusterGroupId:  p.proto.GetClusterGroupId(),
			FieldId:         p.proto.GetFieldId(),
			NumRows:         p.proto.GetNumRows(),
			Nq:              uint32(totalNQ),
		}
		if p.activeSlots > 0 {
			dst.QueryIndices = make([]uint32, 0, p.activeSlots)
			dst.ClusterCounts = make([]uint32, 0, p.activeSlots)
			if p.totalCIDs > 0 {
				dst.ClusterIds = make([]int32, 0, p.totalCIDs)
			}
			if p.needTopks {
				dst.Topks = make([]int32, 0, p.activeSlots)
			}
			if p.needBudgets {
				dst.SearchBudgets = make([]int32, 0, p.activeSlots)
			}
		}
		var offset uint32
		for i, batch := range batches {
			subNQ := uint32(nqs[i])
			h := batch[id]
			if h == nil {
				for q := uint32(0); q < subNQ; q++ {
					dst.QueryIndices = append(dst.QueryIndices, offset+q)
					dst.ClusterCounts = append(dst.ClusterCounts, 0)
					if p.needTopks {
						dst.Topks = append(dst.Topks, 0)
					}
					if p.needBudgets {
						dst.SearchBudgets = append(dst.SearchBudgets, 0)
					}
				}
			} else {
				qIdx := h.GetQueryIndices()
				counts := h.GetClusterCounts()
				topks := h.GetTopks()
				budgets := h.GetSearchBudgets()
				for slot, qi := range qIdx {
					dst.QueryIndices = append(dst.QueryIndices, offset+qi)
					dst.ClusterCounts = append(dst.ClusterCounts, counts[slot])
					if p.needTopks {
						if len(topks) > 0 {
							dst.Topks = append(dst.Topks, topks[slot])
						} else {
							dst.Topks = append(dst.Topks, 0)
						}
					}
					if p.needBudgets {
						if len(budgets) > 0 {
							dst.SearchBudgets = append(dst.SearchBudgets, budgets[slot])
						} else {
							dst.SearchBudgets = append(dst.SearchBudgets, 0)
						}
					}
				}
				dst.ClusterIds = append(dst.ClusterIds, slices.Clone(h.GetClusterIds())...)
			}
			offset += subNQ
		}
		out[id] = dst
	}
	return out
}
