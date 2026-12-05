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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// HasFieldBinding checks the pinned view before decoding request vectors or search plans.
func HasFieldBinding(node *viewpb.QueryViewOfQueryNode, field int64) bool {
	for _, part := range node.GetPartitions() {
		for _, ref := range part.GetClusterStats() {
			if ref.GetScope().GetFieldId() == field {
				return true
			}
		}
	}
	return false
}

// RoutePinned probes each head once across all QueryNodes in this shard. Only
// placement from the leased view can describe which segment owns a group.
// A worker can still choose ordinary search after local parameter optimization
// or when its loaded leaf has no directory, so preserve its original selection.
func RoutePinned(ctx context.Context, plan *viewpb.QueryPlan, view *viewpb.QueryViewOfShard, acquire func(context.Context, *clusteringpb.ClusterSnapshotRef) (*Binding, func())) (routedScopes, fallbackScopes int) {
	req := plan.GetLegacySearchRequest()
	for _, worker := range plan.GetWorkNodes() {
		if worker != nil {
			worker.ClusterHints = nil
		}
	}
	bound := false
	for _, node := range view.GetQueryNode() {
		if HasFieldBinding(node, req.GetFieldId()) {
			bound = true
			break
		}
	}
	if !bound || acquire == nil || !SupportsRequest(req) {
		return
	}
	nodes := make(map[int64]*viewpb.QueryPlanWorkNode)
	for _, worker := range plan.GetWorkNodes() {
		if worker == nil {
			continue
		}
		if qn := worker.GetQueryNode(); qn != nil {
			nodes[qn.GetNodeId()] = worker
		}
	}
	partitions := make(map[int64]bool, len(req.GetPartitionIDs()))
	for _, p := range req.GetPartitionIDs() {
		partitions[p] = true
	}
	var refs []*clusteringpb.ClusterSnapshotRef
	visible := make(map[int64][]Segment)
	owners := make(map[int64]*viewpb.QueryPlanWorkNode)
	for _, node := range view.GetQueryNode() {
		worker := nodes[node.GetNodeId()]
		if worker == nil {
			continue
		}
		selected := qviews.SegmentSelector(worker.GetSegmentSelection())
		for _, part := range node.GetPartitions() {
			if len(partitions) > 0 && !partitions[part.GetPartitionId()] {
				continue
			}
			for _, ref := range part.GetClusterStats() {
				if ref.GetScope().GetPartitionId() == part.GetPartitionId() && ref.GetScope().GetFieldId() == req.GetFieldId() {
					refs = append(refs, ref)
				}
			}
			for _, id := range part.GetSegmentIds() {
				b := part.GetClusterSegments()[id]
				if !selected(id) || b.GetClusterFieldId() != req.GetFieldId() || b.GetClusterGroupId() <= 0 || b.GetNumRows() <= 0 {
					continue
				}
				if _, duplicate := owners[id]; duplicate {
					owners[id] = nil
					continue
				}
				owners[id] = worker
				visible[part.GetPartitionId()] = append(visible[part.GetPartitionId()], Segment{ID: id, Partition: part.GetPartitionId(), Group: b.GetClusterGroupId(), Rows: b.GetNumRows()})
			}
		}
	}
	if len(visible) == 0 {
		return
	}
	fallbackScopes = len(visible)
	remainingBudget := maxHintEntries
	for _, ref := range SelectSnapshotRefs(refs, view.GetMeta().GetCollectionId(), view.GetMeta().GetVchannel()) {
		segments := visible[ref.GetScope().GetPartitionId()]
		if len(segments) == 0 {
			continue
		}
		binding, release := acquire(ctx, ref)
		if binding == nil {
			continue
		}
		var hints map[int64]*clusteringpb.SegmentSearchHints
		if binding.Snapshot.GetVersion() == ref.GetVersion() && proto.Equal(binding.Snapshot.GetScope(), ref.GetScope()) {
			hints = routeWithBudget(ctx, []*Binding{binding}, req, segments, &remainingBudget)
		}
		release()
		applied := false
		for id, h := range hints {
			node := owners[id]
			if node == nil {
				continue
			}
			if node.ClusterHints == nil {
				node.ClusterHints = make(map[int64]*clusteringpb.SegmentSearchHints)
			}
			node.ClusterHints[id] = h
			applied = true
		}
		if applied {
			routedScopes++
			fallbackScopes--
		}
	}
	return
}
