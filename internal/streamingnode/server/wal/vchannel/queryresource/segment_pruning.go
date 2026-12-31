package queryresource

import (
	"context"

	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/optimizer/pruning"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// ComputePruning runs once per data generation, before projecting physical workers.
func (o globalOptimizer) ComputePruning(ctx context.Context, input optimizer.PruningInput) (*optimizer.PlanPruningResult, error) {
	plan, view := input.Group, input.View
	pruneByStats := paramtable.Get().QueryNodeCfg.EnableSegmentPrune.GetAsBool() && len(o.partitionStats) != 0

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
		if pruneByStats {
			var pruningFlags uint32
			excluded, pruningFlags = pruning.Exclude(ctx, o.schema, o.partitionStats, candidates, search, plan.GetLegacyRetrieveRequest(), paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat())
			flags |= pruningFlags
		}
		for _, ids := range candidates {
			for _, id := range ids {
				if _, removed := excluded[id]; !removed {
					selectedBySubquery[i][id] = true
				}
			}
		}
	}
	result := &optimizer.PlanPruningResult{Selected: selectedBySubquery, Partitions: partitionScopes, Advanced: advanced}
	if flags != pruning.NoPruningFlags {
		result.Summary = &viewpb.GlobalOptimizerExecutionSummary{Flags: flags}
	}
	return result, nil
}
