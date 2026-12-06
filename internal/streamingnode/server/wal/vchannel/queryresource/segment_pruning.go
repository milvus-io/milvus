package queryresource

import (
	"context"

	"github.com/milvus-io/milvus/internal/util/clustering"
	"github.com/milvus-io/milvus/internal/util/clusterquery"
	"github.com/milvus-io/milvus/internal/views/optimizer/pruning"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// scalarClusterRefsByPartition extracts the pinned Scalar Cluster Index snapshot refs from
// the leased QueryViewOfShard (never from latest meta) so Phase-1 range pruning matches the
// exact segment set visible to this query.
func (o globalOptimizer) scalarClusterRefsByPartition(view *viewpb.QueryViewOfShard) map[int64]*clusteringpb.ClusterSnapshotRef {
	if o.vectorClusterHeads == nil || o.schema == nil || view == nil {
		return nil
	}
	field := clustering.GetClusteringKeyField(o.schema)
	if field == nil || !clusterutil.IsScalarClusterDataType(field.GetDataType()) {
		return nil
	}
	var refs []*clusteringpb.ClusterSnapshotRef
	for _, node := range view.GetQueryNode() {
		for _, part := range node.GetPartitions() {
			for _, ref := range part.GetClusterStats() {
				if ref.GetScope().GetPartitionId() == part.GetPartitionId() && ref.GetScope().GetFieldId() == field.GetFieldID() {
					refs = append(refs, ref)
				}
			}
		}
	}
	if len(refs) == 0 {
		return nil
	}
	selected := clusterquery.SelectSnapshotRefs(refs, view.GetMeta().GetCollectionId(), view.GetMeta().GetVchannel())
	if len(selected) == 0 {
		return nil
	}
	out := make(map[int64]*clusteringpb.ClusterSnapshotRef, len(selected))
	for _, ref := range selected {
		out[ref.GetScope().GetPartitionId()] = ref
	}
	return out
}

// OptimizePlan makes one global decision per subrequest before grouping work by
// QN. Statistics and topology belong to the leased View, never a latest lookup.
func (o globalOptimizer) OptimizePlan(ctx context.Context, plan *viewpb.QueryPlan, view *viewpb.QueryViewOfShard) (*viewpb.GlobalOptimizerExecutionSummary, error) {
	enablePrune := paramtable.Get().QueryNodeCfg.EnableSegmentPrune.GetAsBool()
	pruneByStats := enablePrune && len(o.partitionStats) != 0
	var scalarClusterRefs map[int64]*clusteringpb.ClusterSnapshotRef
	if enablePrune {
		scalarClusterRefs = o.scalarClusterRefsByPartition(view)
	}
	if !pruneByStats && len(scalarClusterRefs) == 0 {
		return nil, nil
	}
	flags := pruning.NoPruningFlags
	searches := []*internalpb.SearchRequest{plan.GetLegacySearchRequest()}
	advanced := plan.GetLegacySearchRequest().GetIsAdvanced()
	if advanced {
		var err error
		searches, err = viewquery.BuildSubSearchRequests(plan.GetLegacySearchRequest())
		if err != nil {
			return nil, err
		}
	}
	selectedBySubquery := make([]map[int64]bool, len(searches))
	partitionScopes := make([]map[int64]bool, len(searches))
	for i, search := range searches {
		selectedBySubquery[i] = make(map[int64]bool)
		if advanced && plan.GetLegacySearchRequest().GetSubReqs()[i].GetSkip() {
			continue
		}
		partitions := plan.GetLegacyRetrieveRequest().GetPartitionIDs()
		if search != nil {
			partitions = search.GetPartitionIDs()
		}
		wanted := make(map[int64]bool, len(partitions))
		for _, id := range partitions {
			wanted[id] = true
		}
		partitionScopes[i] = wanted
		candidates := make(map[int64][]int64)
		for _, node := range view.GetQueryNode() {
			for _, part := range node.GetPartitions() {
				if len(wanted) == 0 || wanted[part.GetPartitionId()] {
					candidates[part.GetPartitionId()] = append(candidates[part.GetPartitionId()], part.GetSegmentIds()...)
				}
			}
		}
		var excluded map[int64]struct{}
		var pruningFlags uint32
		if pruneByStats {
			excluded, pruningFlags = pruning.Exclude(ctx, o.schema, o.partitionStats, candidates, search, plan.GetLegacyRetrieveRequest(), paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat())
		} else {
			excluded = make(map[int64]struct{})
		}
		if len(scalarClusterRefs) > 0 {
			routeCtx, cancel := context.WithTimeout(ctx, clusterHeadRouteWaitWindow)
			prunedByPart := make(map[int64]map[int64]bool, len(scalarClusterRefs))
			for partID, ref := range scalarClusterRefs {
				if len(wanted) > 0 && !wanted[partID] {
					continue
				}
				binding, release := o.vectorClusterHeads.acquire(routeCtx, ref)
				if binding == nil {
					continue
				}
				pruned := pruning.PruneScalarClusterGroups(o.schema, binding.Snapshot, search, plan.GetLegacyRetrieveRequest())
				release()
				if len(pruned) > 0 {
					prunedByPart[partID] = pruned
				}
			}
			cancel()
			if len(prunedByPart) > 0 {
				prunedAny := false
				for _, node := range view.GetQueryNode() {
					for _, part := range node.GetPartitions() {
						prunedGroups := prunedByPart[part.GetPartitionId()]
						if len(prunedGroups) == 0 {
							continue
						}
						for _, segID := range part.GetSegmentIds() {
							b := part.GetClusterSegments()[segID]
							if b != nil && prunedGroups[b.GetClusterGroupId()] {
								excluded[segID] = struct{}{}
								prunedAny = true
							}
						}
					}
				}
				if prunedAny {
					pruningFlags |= 1 << viewpb.GlobalOptimizerExecutionSummary_PrunedByScalarFiltering
				}
			}
		}
		for _, ids := range candidates {
			for _, id := range ids {
				if _, removed := excluded[id]; !removed {
					selectedBySubquery[i][id] = true
				}
			}
		}
		flags |= pruningFlags
	}
	assignments := make(map[int64]*viewpb.QueryViewOfQueryNode)
	for _, node := range view.GetQueryNode() {
		assignments[node.GetNodeId()] = node
	}
	workers := plan.WorkNodes[:0]
	for _, worker := range plan.WorkNodes {
		if worker.GetQueryNode() == nil {
			workers = append(workers, worker)
			continue
		}
		node := assignments[worker.GetQueryNode().GetNodeId()]
		all := make([]int64, 0)
		union := make(map[int64]bool)
		for _, part := range node.GetPartitions() {
			all = append(all, part.GetSegmentIds()...)
		}
		for i, selected := range selectedBySubquery {
			removed := make(map[int64]struct{})
			for _, id := range all {
				if selected[id] {
					union[id] = true
				} else {
					removed[id] = struct{}{}
				}
			}
			if advanced {
				// Each subrequest executes within its own partition scope. Keep the
				// worker union below relative to full membership for retained requery.
				scoped := all
				if wanted := partitionScopes[i]; len(wanted) != 0 {
					scoped = nil
					for _, part := range node.GetPartitions() {
						if wanted[part.GetPartitionId()] {
							scoped = append(scoped, part.GetSegmentIds()...)
						}
					}
				}
				worker.SubSelections = append(worker.SubSelections, qviews.SelectSegments(scoped, removed))
			}
		}
		if len(union) == 0 {
			continue
		}
		removed := make(map[int64]struct{})
		for _, id := range all {
			if !union[id] {
				removed[id] = struct{}{}
			}
		}
		worker.SegmentSelection = qviews.SelectSegments(all, removed)
		if worker.SegmentSelection.GetMode() == viewpb.SegmentSelection_All {
			// Singular All can omit the envelope; hybrid slots cannot be omitted.
			worker.SegmentSelection = nil
		}
		workers = append(workers, worker)
	}
	plan.WorkNodes = workers
	if flags == pruning.NoPruningFlags {
		return nil, nil
	}
	return &viewpb.GlobalOptimizerExecutionSummary{Flags: flags}, nil
}
