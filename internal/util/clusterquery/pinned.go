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
	"context"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// PinnedClusterView holds the immutable, synchronously prepared cluster resources
// for one StreamingNode QueryView (DataVersion), completely decoupled from view.proto.
type PinnedClusterView struct {
	// Partitions maps partition_id -> ready partition cluster binding (Vector or Scalar).
	Partitions map[int64]*Binding
	// Segments maps segment_id -> clustered L2 segment descriptor (Group > 0).
	Segments map[int64]Segment
}

// RoutePinnedView executes 100% lock-free in-memory Phase-1 Vector routing on an Up QueryView:
//  1. Bypasses Time Travel requests crossing the view's physical compaction/GC window;
//  2. Probes each partition's HeadIndex once with EmptyClusterBitset and applies per-segment
//     2nd-level MCCC pruning while preserving distance-first cluster_ids ordering;
//  3. Strips every all-nq HINT_MODE_PRUNED_EMPTY clustered segment from its owning
//     QueryWorkNode.SegmentSelection and VectorClusterHints (and omits any QueryWorkNode
//     where zero segments in requested partitions survive).
func RoutePinnedView(
	ctx context.Context,
	plan *viewpb.QueryPlan,
	view *viewpb.QueryViewOfShard,
	pinned *PinnedClusterView,
) (routedScopes, fallbackScopes int, prunedAnySegments bool) {
	if plan == nil || view == nil {
		return 0, 0, false
	}
	req := plan.GetLegacySearchRequest()
	for _, worker := range plan.GetWorkNodes() {
		if worker != nil {
			worker.VectorClusterHints = nil
		}
	}
	// Time Travel across physical compaction/GC window bypasses Phase-1 cluster routing.
	if plan.GetMvcc() != nil && view.GetMeta() != nil &&
		plan.GetMvcc().GetTransformingTimetick() > 0 &&
		view.GetMeta().GetTransformStartAfterTimetick() > 0 &&
		plan.GetMvcc().GetTransformingTimetick() < view.GetMeta().GetTransformStartAfterTimetick() {
		return 0, 0, false
	}
	if pinned == nil || len(pinned.Partitions) == 0 {
		return 0, 0, false
	}
	shape, ok := RequestProbeShape(req)
	if !ok {
		return 0, 0, false
	}

	hasMatchingField := false
	for _, b := range pinned.Partitions {
		if b != nil && b.Snapshot != nil && b.Snapshot.GetVector() != nil &&
			b.Snapshot.GetScope().GetFieldId() == req.GetFieldId() {
			hasMatchingField = true
			break
		}
	}
	if !hasMatchingField {
		return 0, 0, false
	}

	workersByQN := make(map[int64]*viewpb.QueryPlanWorkNode, len(plan.GetWorkNodes()))
	for _, worker := range plan.GetWorkNodes() {
		if worker != nil && worker.GetQueryNode() != nil {
			workersByQN[worker.GetQueryNode().GetNodeId()] = worker
		}
	}
	qnViews := make(map[int64]*viewpb.QueryViewOfQueryNode, len(view.GetQueryNode()))
	for _, qn := range view.GetQueryNode() {
		if qn != nil {
			qnViews[qn.GetNodeId()] = qn
		}
	}

	wantedPartitions := make(map[int64]bool, len(req.GetPartitionIDs()))
	for _, p := range req.GetPartitionIDs() {
		wantedPartitions[p] = true
	}

	visibleByPart := make(map[int64][]Segment)
	partOrder := make([]int64, 0, len(pinned.Partitions))
	owners := make(map[int64]*viewpb.QueryPlanWorkNode)

	for _, node := range view.GetQueryNode() {
		worker := workersByQN[node.GetNodeId()]
		if worker == nil {
			continue
		}
		selected := qviews.SegmentSelector(worker.GetSegmentSelection())
		for _, part := range node.GetPartitions() {
			partID := part.GetPartitionId()
			if len(wantedPartitions) > 0 && !wantedPartitions[partID] {
				continue
			}
			partRowCounts := part.GetSegmentRowCounts()
			hasAlignedRowCounts := len(partRowCounts) == len(part.GetSegmentIds())
			for segIdx, id := range part.GetSegmentIds() {
				if !selected(id) {
					continue
				}
				seg, isClustered := pinned.Segments[id]
				if !isClustered || seg.Group <= 0 || seg.Rows <= 0 {
					continue
				}
				if hasAlignedRowCounts && partRowCounts[segIdx] > 0 && partRowCounts[segIdx] != seg.Rows {
					// Lease row count diverges from cached MCCC descriptor: leave segment unrouted
					// (fail-open full-segment scan) rather than pruning it in Phase 1.
					continue
				}
				if _, duplicate := owners[id]; duplicate {
					owners[id] = nil
					continue
				}
				owners[id] = worker
				if _, seenPart := visibleByPart[partID]; !seenPart {
					partOrder = append(partOrder, partID)
				}
				visibleByPart[partID] = append(visibleByPart[partID], Segment{
					ID:        id,
					Partition: partID,
					Group:     seg.Group,
					Rows:      seg.Rows,
					IndexType: seg.IndexType,
				})
			}
		}
	}
	if len(visibleByPart) == 0 {
		return 0, 0, false
	}

	fallbackScopes = len(visibleByPart)
	decoded, ok := decodeRouteRequestWithShape(req, shape)
	if !ok {
		return 0, fallbackScopes, false
	}
	remainingBudget := maxHintEntries
	for _, partID := range partOrder {
		segs := visibleByPart[partID]
		b := pinned.Partitions[partID]
		if b == nil || b.Snapshot == nil || b.Snapshot.GetVector() == nil ||
			b.Snapshot.GetScope().GetCollectionId() != view.GetMeta().GetCollectionId() ||
			b.Snapshot.GetScope().GetChannel() != view.GetMeta().GetVchannel() ||
			b.Snapshot.GetScope().GetPartitionId() != partID ||
			b.Snapshot.GetScope().GetFieldId() != req.GetFieldId() {
			continue
		}
		hints := routeDecodedWithBudget(ctx, decoded, []*Binding{b}, segs, &remainingBudget)
		applied := false
		for id, h := range hints {
			worker := owners[id]
			if worker == nil {
				continue
			}
			if worker.VectorClusterHints == nil {
				worker.VectorClusterHints = make(map[int64]*clusteringpb.VectorSegmentSearchHints)
			}
			worker.VectorClusterHints[id] = h
			applied = true
		}
		if applied {
			routedScopes++
			fallbackScopes--
		}
	}

	// Strip every all-nq pruned-empty clustered segment individually from its
	// QueryWorkNode.SegmentSelection and VectorClusterHints; omit any QueryWorkNode whose
	// requested partitions retain zero surviving segments.
	nq := req.GetNq()
	keptWorkers := plan.WorkNodes[:0]
	for _, worker := range plan.WorkNodes {
		if worker == nil || worker.GetQueryNode() == nil {
			// StreamingWorkNode serves growing segments and is never pruned by sealed cluster hints.
			if worker != nil {
				keptWorkers = append(keptWorkers, worker)
			}
			continue
		}
		node := qnViews[worker.GetQueryNode().GetNodeId()]
		if node == nil {
			keptWorkers = append(keptWorkers, worker)
			continue
		}
		selected := qviews.SegmentSelector(worker.GetSegmentSelection())
		allNodeSegs := make([]int64, 0)
		hasUnclustered := false
		hasActiveClustered := false
		prunedOnNode := make(map[int64]struct{})
		excludedFromAll := make(map[int64]struct{})

		for _, part := range node.GetPartitions() {
			partID := part.GetPartitionId()
			inScope := len(wantedPartitions) == 0 || wantedPartitions[partID]
			for _, id := range part.GetSegmentIds() {
				allNodeSegs = append(allNodeSegs, id)
				if !selected(id) {
					excludedFromAll[id] = struct{}{}
					continue
				}
				if !inScope {
					continue
				}
				seg, isClustered := pinned.Segments[id]
				if !isClustered || seg.Group <= 0 || seg.Rows <= 0 {
					hasUnclustered = true
					continue
				}
				h := worker.GetVectorClusterHints()[id]
				if Empty(h, nq) {
					prunedOnNode[id] = struct{}{}
				} else {
					hasActiveClustered = true
				}
			}
		}

		if len(prunedOnNode) > 0 {
			for id := range prunedOnNode {
				excludedFromAll[id] = struct{}{}
				if worker.VectorClusterHints != nil {
					delete(worker.VectorClusterHints, id)
				}
			}
			if len(worker.VectorClusterHints) == 0 {
				worker.VectorClusterHints = nil
			}
			worker.SegmentSelection = qviews.SelectSegments(allNodeSegs, excludedFromAll)
			prunedAnySegments = true
			if !hasUnclustered && !hasActiveClustered {
				// Omit the QueryWorkNode completely when no segments in requested partitions survive,
				// eliminating the Phase-2 SearchOnView RPC to that QueryNode.
				continue
			}
		}
		keptWorkers = append(keptWorkers, worker)
	}
	plan.WorkNodes = keptWorkers
	return routedScopes, fallbackScopes, prunedAnySegments
}
