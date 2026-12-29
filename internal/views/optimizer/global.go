package optimizer

import (
	"context"
	"slices"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// GlobalOptimizer optimizes a request using global query view information.
// Runs on StreamingNode during Phase 1 of the two-phase query process.
// Has access to all segments across all nodes via the query view.
//
// Implementations include BM25 IDF computation and search parameter tuning.
type GlobalOptimizer interface {
	ComputePruning(context.Context, PruningInput) (*PlanPruningResult, error)
	OptimizeSearch(ctx context.Context, req *internalpb.SearchRequest) (SearchOptimization, error)
	OptimizeRetrieve(ctx context.Context, req *internalpb.RetrieveRequest) error
}

type SearchOptimization struct {
	Skip bool
}

// NewNoopGlobalOptimizer returns a GlobalOptimizer that performs no optimization.
func NewNoopGlobalOptimizer() GlobalOptimizer {
	return noopGlobalOptimizer{}
}

type noopGlobalOptimizer struct{}

func (noopGlobalOptimizer) OptimizeSearch(context.Context, *internalpb.SearchRequest) (SearchOptimization, error) {
	return SearchOptimization{}, nil
}

func (noopGlobalOptimizer) OptimizeRetrieve(context.Context, *internalpb.RetrieveRequest) error {
	return nil
}

func (noopGlobalOptimizer) ComputePruning(_ context.Context, input PruningInput) (*PlanPruningResult, error) {
	search := input.Group.GetLegacySearchRequest()
	scopes := [][]int64{search.GetPartitionIDs()}
	if search.GetIsAdvanced() {
		scopes = nil
		for _, sub := range search.SubReqs {
			scopes = append(scopes, sub.PartitionIDs)
		}
	}
	if input.Group.GetLegacyRetrieveRequest() != nil {
		scopes[0] = input.Group.GetLegacyRetrieveRequest().PartitionIDs
	}
	result := &PlanPruningResult{Advanced: search.GetIsAdvanced()}
	for i, scope := range scopes {
		selected := map[int64]bool{}
		parts := map[int64]bool{}
		for _, id := range scope {
			parts[id] = true
		}
		if !result.Advanced || !search.SubReqs[i].Skip {
			for _, qn := range input.View.GetQueryNode() {
				for _, part := range qn.Partitions {
					if len(scope) == 0 || parts[part.PartitionId] {
						for _, id := range part.SegmentIds {
							selected[id] = true
						}
					}
				}
			}
		}
		result.Selected = append(result.Selected, selected)
		result.Partitions = append(result.Partitions, parts)
	}
	return result, nil
}

type PruningInput struct {
	Group *viewpb.QueryPlanGroup
	View  *viewpb.QueryViewOfShard
}

type PlanPruningResult struct {
	Summary    *viewpb.GlobalOptimizerExecutionSummary
	Selected   []map[int64]bool
	Partitions []map[int64]bool
	Advanced   bool
}

// SegmentStats aligns rows with a sorted logical membership, independent of QN placement.
func (r *PlanPruningResult) SegmentStats(rows map[int64]int64, sub int) (uint32, []int64) {
	selected := r.Selected[sub]
	ids := make([]int64, 0, len(selected))
	for id := range selected {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for i, id := range ids {
		count, ok := rows[id]
		if !ok {
			return uint32(len(ids)), nil
		}
		ids[i] = count
	}
	return uint32(len(ids)), ids
}

// ProjectWorkNodes consumes a fresh worker slice. Sub-selections use each
// subquery's partition scope, retained reads need the full membership union.
func (r *PlanPruningResult) ProjectWorkNodes(base []*viewpb.QueryPlanWorkNode, view *viewpb.QueryViewOfShard) []*viewpb.QueryPlanWorkNode {
	if len(r.Selected) == 0 {
		return base
	}
	assignments := make(map[int64]*viewpb.QueryViewOfQueryNode)
	for _, node := range view.GetQueryNode() {
		assignments[node.GetNodeId()] = node
	}
	workers := base[:0]
	for _, worker := range base {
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
		for i, selected := range r.Selected {
			removed := make(map[int64]struct{})
			for _, id := range all {
				if selected[id] {
					union[id] = true
				} else {
					removed[id] = struct{}{}
				}
			}
			if r.Advanced {
				// Each subrequest executes within its own partition scope. Keep the
				// worker union below relative to full membership for retained requery.
				scoped := all
				if wanted := r.Partitions[i]; len(wanted) != 0 {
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
	return workers
}
