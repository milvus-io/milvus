package adaptor

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func optimizeRequest(ctx context.Context, req *viewpb.GetQueryPlanRequest, lease *snview.QueryViewLease, readRuntime *queryresource.ReadRuntime) (*viewpb.QueryPlanGroup, bool, error) {
	runtime := readRuntime.QueryRuntime
	plan := &viewpb.QueryPlanGroup{LoadInfoVersion: lease.Meta.LoadInfoVersion}
	var err error
	var skipSearch bool
	switch request := req.GetRequest().(type) {
	case *viewpb.GetQueryPlanRequest_StatisticsRequest:
		statistics := proto.Clone(request.StatisticsRequest).(*viewpb.StatisticsRequest)
		statistics.PartitionIds, err = runtime.ResolvePartitions(lease.Meta.GetLoadInfoVersion(), statistics.GetPartitionIds())
		if err != nil {
			return nil, false, err
		}
		plan.Request = &viewpb.QueryPlanGroup_StatisticsRequest{StatisticsRequest: statistics}
	case *viewpb.GetQueryPlanRequest_LegacySearchRequest:
		if request.LegacySearchRequest == nil {
			return nil, false, viewerror.NewUnknownError("query plan request misses legacy search request")
		}
		searchReq := proto.CloneOf(request.LegacySearchRequest)
		if len(searchReq.GetPartitionIDs()) == 0 && len(req.GetPartitionIds()) > 0 {
			searchReq.PartitionIDs = append([]int64(nil), req.GetPartitionIds()...)
		}
		searchReq.PartitionIDs, err = runtime.ResolvePartitions(lease.Meta.GetLoadInfoVersion(), searchReq.GetPartitionIDs())
		if err != nil {
			return nil, false, err
		}
		for _, sub := range searchReq.GetSubReqs() {
			if sub == nil {
				continue
			}
			if len(sub.GetPartitionIDs()) == 0 {
				sub.PartitionIDs = append([]int64(nil), searchReq.PartitionIDs...)
			}
			sub.PartitionIDs, err = runtime.ResolvePartitions(lease.Meta.GetLoadInfoVersion(), sub.GetPartitionIDs())
			if err != nil {
				return nil, false, err
			}
		}
		optimizer := readRuntime.GlobalOptimizer()
		optTimer := planOptimize.Begin()
		optimization, err := optimizer.OptimizeSearch(ctx, searchReq)
		optTimer.End(err)
		if err != nil {
			return nil, false, err
		}
		skipSearch = optimization.Skip
		plan.Request = &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: searchReq}
	case *viewpb.GetQueryPlanRequest_LegacyRetrieveRequest:
		if request.LegacyRetrieveRequest == nil {
			return nil, false, viewerror.NewUnknownError("query plan request misses legacy retrieve request")
		}
		retrieveReq := proto.CloneOf(request.LegacyRetrieveRequest)
		if len(retrieveReq.GetPartitionIDs()) == 0 && len(req.GetPartitionIds()) > 0 {
			retrieveReq.PartitionIDs = append([]int64(nil), req.GetPartitionIds()...)
		}
		retrieveReq.PartitionIDs, err = runtime.ResolvePartitions(lease.Meta.GetLoadInfoVersion(), retrieveReq.GetPartitionIDs())
		if err != nil {
			return nil, false, err
		}
		optimizer := readRuntime.GlobalOptimizer()
		optTimer := planOptimize.Begin()
		optErr := optimizer.OptimizeRetrieve(ctx, retrieveReq)
		optTimer.End(optErr)
		if err := optErr; err != nil {
			return nil, false, err
		}
		plan.Request = &viewpb.QueryPlanGroup_LegacyRetrieveRequest{LegacyRetrieveRequest: retrieveReq}
	default:
		return nil, false, viewerror.NewUnknownError("query plan request misses legacy request")
	}
	return plan, skipSearch, nil
}

type queryPlanGrowingRuntime interface {
	MayHaveVisibleGrowingSegments(dataVersion qviews.DataVersion, growingTimetick uint64, transformingTimetick uint64, partitionIDs []int64) bool
}

type queryPlanWorkNodeOptions struct {
	ignoreGrowing bool
	partitionIDs  []int64
	// Hybrid dispatch uses the union above; commonPartitions is the intersection
	// of non-skipped scopes. Nil means every subquery accepts all partitions.
	advanced         bool
	commonPartitions map[int64]struct{}
	runtime          queryPlanGrowingRuntime
	mvcc             *viewpb.QueryPlanMVCC
}

func searchQueryPlanWorkNodeOptions(req *internalpb.SearchRequest, runtime queryPlanGrowingRuntime, mvcc *viewpb.QueryPlanMVCC) queryPlanWorkNodeOptions {
	if !req.GetIsAdvanced() {
		return queryPlanWorkNodeOptions{
			ignoreGrowing: req.GetIgnoreGrowing(),
			partitionIDs:  req.GetPartitionIDs(),
			runtime:       runtime,
			mvcc:          mvcc,
		}
	}

	ignoreGrowing := true
	allPartitions := false
	partitionSet := make(map[int64]struct{})
	var commonPartitions map[int64]struct{}
	for _, subReq := range req.GetSubReqs() {
		if subReq.GetSkip() {
			continue
		}
		if !subReq.GetIgnoreGrowing() {
			ignoreGrowing = false
		}
		if len(subReq.GetPartitionIDs()) == 0 {
			allPartitions = true
			continue
		}
		subPartitions := make(map[int64]struct{}, len(subReq.GetPartitionIDs()))
		for _, partitionID := range subReq.GetPartitionIDs() {
			partitionSet[partitionID] = struct{}{}
			subPartitions[partitionID] = struct{}{}
		}
		if commonPartitions == nil {
			commonPartitions = subPartitions
		} else {
			for partitionID := range commonPartitions {
				if _, ok := subPartitions[partitionID]; !ok {
					delete(commonPartitions, partitionID)
				}
			}
		}
	}

	var partitionIDs []int64
	if !allPartitions {
		partitionIDs = make([]int64, 0, len(partitionSet))
		for partitionID := range partitionSet {
			partitionIDs = append(partitionIDs, partitionID)
		}
	}
	return queryPlanWorkNodeOptions{
		ignoreGrowing:    ignoreGrowing,
		partitionIDs:     partitionIDs,
		advanced:         true,
		commonPartitions: commonPartitions,
		runtime:          runtime,
		mvcc:             mvcc,
	}
}

func buildQueryPlanWorkNodes(view *viewpb.QueryViewOfShard, options queryPlanWorkNodeOptions) ([]*viewpb.QueryPlanWorkNode, bool) {
	nodes := make([]*viewpb.QueryPlanWorkNode, 0, 1+len(view.GetQueryNode()))
	if queryPlanIncludesStreamingNode(view, options) {
		nodes = append(nodes, &viewpb.QueryPlanWorkNode{
			Node: &viewpb.QueryPlanWorkNode_StreamingNode{
				StreamingNode: &viewpb.StreamingWorkNode{
					Pchannel: qviews.NewStreamingNodeFromVChannel(view.GetMeta().GetVchannel()).PChannel,
				},
			},
		})
	}
	// Build request membership once, shared by all QNs. Collect summary facts in
	// the same partition pass used to select workers, without visiting segment IDs.
	var selectedPartitions map[int64]struct{}
	if len(options.partitionIDs) > 0 {
		selectedPartitions = make(map[int64]struct{}, len(options.partitionIDs))
		for _, id := range options.partitionIDs {
			selectedPartitions[id] = struct{}{}
		}
	}
	commonPartitions := selectedPartitions
	if options.advanced {
		commonPartitions = options.commonPartitions
	}
	filtered := false
	for _, qn := range view.GetQueryNode() {
		selected := false
		for _, partition := range qn.GetPartitions() {
			if len(partition.GetSegmentIds()) == 0 {
				continue
			}
			_, included := selectedPartitions[partition.GetPartitionId()]
			selected = selected || selectedPartitions == nil || included
			if !filtered && commonPartitions != nil {
				_, common := commonPartitions[partition.GetPartitionId()]
				filtered = !common
			}
			if selected && (filtered || commonPartitions == nil) {
				break
			}
		}
		if !selected {
			continue
		}
		nodes = append(nodes, &viewpb.QueryPlanWorkNode{
			Node: &viewpb.QueryPlanWorkNode_QueryNode{
				QueryNode: &viewpb.QueryWorkNode{NodeId: qn.GetNodeId()},
			},
		})
	}
	return nodes, filtered
}

func queryPlanIncludesStreamingNode(view *viewpb.QueryViewOfShard, options queryPlanWorkNodeOptions) bool {
	if view.GetStreamingNode() == nil || options.ignoreGrowing {
		return false
	}
	if options.runtime == nil || options.mvcc == nil {
		return true
	}
	return options.runtime.MayHaveVisibleGrowingSegments(
		qviews.FromProtoDataVersion(view.GetMeta().GetVersion().GetDataVersion()),
		options.mvcc.GetGrowingTimetick(),
		options.mvcc.GetTransformingTimetick(),
		options.partitionIDs,
	)
}

func searchOptimizationInfo(plan *viewpb.QueryPlanGroup, pruning *optimizer.PlanPruningResult, rowsByID map[int64]int64, runtime *queryresource.ReadRuntime) (*viewpb.QueryPlanClientOptimizeInfo, error) {
	search := plan.GetLegacySearchRequest()
	if !search.GetIsAdvanced() {
		count, rows := pruning.SegmentStats(rowsByID, 0)
		info, err := runtime.SearchOptimizationInfo(search.GetFieldId(), count, rows)
		if err != nil {
			return nil, err
		}
		return &viewpb.QueryPlanClientOptimizeInfo{SearchOptimization: info}, nil
	}

	infos := make([]*viewpb.SearchOptimizationInfo, len(search.GetSubReqs()))
	for i, sub := range search.GetSubReqs() {
		if sub == nil || sub.GetSkip() {
			infos[i] = &viewpb.SearchOptimizationInfo{}
			continue
		}
		count, rows := pruning.SegmentStats(rowsByID, i)
		info, err := runtime.SearchOptimizationInfo(sub.GetFieldId(), count, rows)
		if err != nil {
			return nil, err
		}
		infos[i] = info
	}
	return &viewpb.QueryPlanClientOptimizeInfo{SubSearchOptimizations: infos}, nil
}

func (g *stagedGroup) project(ctx context.Context, l *snview.QueryViewLease, rt *queryresource.ReadRuntime, mvcc *viewpb.QueryPlanMVCC, skip bool) ([]*viewpb.QueryPlanWorkNode, error) {
	if skip {
		return nil, nil
	}
	options := queryPlanWorkNodeOptions{runtime: rt.QueryRuntime, mvcc: mvcc}
	switch {
	case g.wire.GetStatisticsRequest() != nil:
		options.ignoreGrowing = true
		options.partitionIDs = g.wire.GetStatisticsRequest().PartitionIds
	case g.wire.GetLegacySearchRequest() != nil:
		options = searchQueryPlanWorkNodeOptions(g.wire.GetLegacySearchRequest(), rt.QueryRuntime, mvcc)
	default:
		r := g.wire.GetLegacyRetrieveRequest()
		options.ignoreGrowing = r.GetIgnoreGrowing()
		options.partitionIDs = r.GetPartitionIDs()
	}
	timer := planNodes.Begin()
	nodes, filtered := buildQueryPlanWorkNodes(l.View, options)
	timer.End(nil)
	if g.wire.GetStatisticsRequest() != nil {
		return nodes, nil
	}
	if g.pruning == nil {
		result, err := rt.GlobalOptimizer().ComputePruning(ctx, optimizer.PruningInput{Group: g.wire, View: l.View})
		if err != nil {
			return nil, err
		}
		g.pruning = result
		if filtered {
			if result.Summary == nil {
				result.Summary = &viewpb.GlobalOptimizerExecutionSummary{}
			}
			result.Summary.Flags |= 1 << viewpb.GlobalOptimizerExecutionSummary_PrunedByPartitionFiltering
		}
		if result.Summary != nil {
			g.wire.ExecutionSummary = &viewpb.ExecutionSummary{GlobalOptimizer: result.Summary}
		}
	}
	if g.wire.GetLegacySearchRequest() != nil {
		for _, qn := range l.View.GetQueryNode() {
			for _, part := range qn.Partitions {
				if len(part.SegmentIds) == len(part.SegmentRowCounts) {
					for i, id := range part.SegmentIds {
						g.rows[id] = part.SegmentRowCounts[i]
					}
				}
			}
		}
	}
	return g.pruning.ProjectWorkNodes(nodes, l.View), nil
}
