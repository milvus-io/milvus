package queryresource

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/views/optimizer/pruning"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// OptimizePlan makes one global decision per subrequest before grouping work by
// QN. Statistics and topology belong to the leased View, never a latest lookup.
func (o globalOptimizer) OptimizePlan(ctx context.Context, plan *viewpb.QueryPlan, view *viewpb.QueryViewOfShard) (*viewpb.GlobalOptimizerExecutionSummary, error) {
	cfg := &paramtable.Get().QueryNodeCfg
	hasPartitionStats := cfg.EnableSegmentPrune.GetAsBool() && len(o.partitionStats) != 0
	isTimeTravel := plan.GetMvcc() != nil && view.GetMeta() != nil &&
		plan.GetMvcc().GetTransformingTimetick() > 0 &&
		view.GetMeta().GetTransformStartAfterTimetick() > 0 &&
		plan.GetMvcc().GetTransformingTimetick() < view.GetMeta().GetTransformStartAfterTimetick()
	hasClusterSnapshots := !isTimeTravel && cfg.EnableClusterIndexPrune.GetAsBool() && o.clusterView != nil && len(o.clusterView.Partitions) != 0
	if !hasPartitionStats && !hasClusterSnapshots {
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
		excluded := make(map[int64]struct{})
		var pruningFlags uint32
		if hasPartitionStats {
			legacyCandidates := candidates
			if hasClusterSnapshots && search != nil {
				filtered := make(map[int64][]int64, len(candidates))
				for partID, ids := range candidates {
					binding := o.clusterView.Partitions[partID]
					if binding != nil && binding.Snapshot != nil && binding.Snapshot.GetVector() != nil {
						continue
					}
					filtered[partID] = ids
				}
				legacyCandidates = filtered
			}
			if len(legacyCandidates) > 0 {
				excluded, pruningFlags = pruning.Exclude(ctx, o.schema, o.partitionStats, legacyCandidates, search, plan.GetLegacyRetrieveRequest(), paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat())
			}
		}
		if hasClusterSnapshots {
			var parsedPlan *planpb.PlanNode
			planChecked := false
			for partID, ids := range candidates {
				binding := o.clusterView.Partitions[partID]
				if binding == nil || binding.Snapshot == nil {
					continue
				}
				if !planChecked {
					planChecked = true
					var planBytes []byte
					if search != nil {
						planBytes = search.GetSerializedExprPlan()
					} else if retrieve := plan.GetLegacyRetrieveRequest(); retrieve != nil {
						planBytes = retrieve.GetSerializedExprPlan()
					}
					if len(planBytes) > 0 {
						var decoded planpb.PlanNode
						if proto.Unmarshal(planBytes, &decoded) == nil {
							parsedPlan = &decoded
						}
					}
				}
				if parsedPlan == nil {
					break
				}
				prunedGroups := pruning.PruneScalarClusterGroupsWithPlan(o.schema, binding.Snapshot, parsedPlan)
				if len(prunedGroups) == 0 {
					continue
				}
				for _, segID := range ids {
					seg, isClustered := o.clusterView.Segments[segID]
					if !isClustered || seg.Group <= 0 {
						continue
					}
					if prunedGroups[seg.Group] {
						excluded[segID] = struct{}{}
						pruningFlags |= 1 << viewpb.GlobalOptimizerExecutionSummary_PrunedByScalarFiltering
					}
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
