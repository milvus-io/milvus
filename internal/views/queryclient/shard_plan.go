package queryclient

import (
	"context"

	"google.golang.org/protobuf/proto"

	commonpb "github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/views/queryclient/routing"
	"github.com/milvus-io/milvus/internal/views/queryclient/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Each Phase 1 result owns its worker plan, routing observations and WAL binding.
type plannedShard struct {
	response            *executionPlan
	mirror              *routing.CandidateRoute
	warmupTimeoutMs     int64
	hasDifferentReplica bool
	plan                *ShardPlan
	opts                dispatchOptions
}

func (s *shardExecutor) planShard(ctx context.Context, vchannel string, params *shardExecParams, attempt *routingAttempt, r *shardRetryState, bypass bool, opts wal.PlanOptions) error {
	req := params.buildPlanReq(vchannel)
	req.PrimaryOnly = bypass || params.mode != execBatch
	req.RoutingConstraints = attempt.constraints
	if !bypass {
		req.RoutingConstraints = nil
		if len(attempt.gone) > 0 {
			req.RoutingConstraints = &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: attempt.gone}
		}
	}
	timer := clientPlan.Begin()
	resp, source, err := s.executeGetQueryPlan(ctx, vchannel, req, params, opts)
	timer.End(err)
	if err != nil {
		return err
	}
	plan, err := routing.ParsePlan(req, resp, source)
	if err != nil {
		return err
	}
	r.resolved = plan
	r.tried = make(map[qviews.QueryViewKey]struct{})
	r.replicas = make(map[int64]struct{})
	// Preserve the failed replica across fresh plans, including RO fallback.
	if r.overload != nil && r.overload.replicaID != 0 {
		r.replicas[r.overload.replicaID] = struct{}{}
	}
	return nil
}

// An empty slot explicitly disables speculative planning for statistics.
type planHedgeSlot struct {
	retry *QueryRetryContext
	key   logicalShard
}

func (s planHedgeSlot) Available() bool {
	return s.retry != nil && s.retry.CanClaimPlanHedge(s.key)
}

func (s planHedgeSlot) TryClaim() bool {
	return s.retry != nil && s.retry.TryClaimPlanHedge(s.key)
}

// executeGetQueryPlan preserves the requested snapshot or consistency level for Phase 1.
func (s *shardExecutor) executeGetQueryPlan(
	ctx context.Context,
	vchannel string,
	planReq *viewpb.GetQueryPlanRequest,
	params *shardExecParams, opts wal.PlanOptions,
) (*viewpb.GetQueryPlanResponse, *types.PChannelInfoAssigned, error) {
	if params.mvcc != nil && params.barrierMVCC != 0 {
		return nil, nil, merr.WrapErrServiceInternalMsg("query specifies both executor MVCC and BarrierMVCC")
	}
	if params.mvcc != nil {
		planReq.Mvcc = &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: proto.Clone(params.mvcc).(*viewpb.QueryPlanMVCC)}
	} else {
		barrier := params.barrierMVCC
		if barrier == 0 && params.consistencyLevel == commonpb.ConsistencyLevel_Customized {
			barrier = max(planReq.GetLegacySearchRequest().GetGuaranteeTimestamp(), planReq.GetLegacyRetrieveRequest().GetGuaranteeTimestamp())
		}
		if barrier != 0 {
			planReq.Mvcc = &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: barrier}
		} else {
			planReq.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: params.consistencyLevel}
		}
	}
	var slot planHedgeSlot
	if planReq.GetStatisticsRequest() == nil {
		slot = planHedgeSlot{QueryRetryContextFromContext(ctx), logicalShard{params.collectionID, vchannel}}
	}
	opts.HedgeSlot = slot
	return s.wal.GetQueryPlan(ctx, vchannel, planReq, opts)
}

func legacySearchRequestForNode(plan *executionPlan, node qviews.WorkNode) *internalpb.SearchRequest {
	req := proto.Clone(plan.GetLegacySearchRequest()).(*internalpb.SearchRequest)
	req.MvccTimestamp = legacyMVCCForNode(plan.Mvcc, node)
	return req
}

func legacyRetrieveRequestForNode(plan *executionPlan, node qviews.WorkNode) *internalpb.RetrieveRequest {
	req := proto.Clone(plan.GetLegacyRetrieveRequest()).(*internalpb.RetrieveRequest)
	req.MvccTimestamp = legacyMVCCForNode(plan.Mvcc, node)
	return req
}

func legacyMVCCForNode(mvcc *viewpb.QueryPlanMVCC, node qviews.WorkNode) uint64 {
	if mvcc == nil {
		return 0
	}
	if node.NodeType() == qviews.NodeTypeStreamingNode {
		return mvcc.GetGrowingTimetick()
	}
	return mvcc.GetTransformingTimetick()
}

func isEmptySuccessfulQueryResponse(resp *viewpb.QueryOnViewResponse) bool {
	result := resp.GetLegacyResults()
	if result == nil || !merr.Ok(result.GetStatus()) {
		return false
	}
	return result.GetAllRetrieveCount() == 0 &&
		typeutil.GetSizeOfIDs(result.GetIds()) == 0 &&
		len(result.GetFieldsData()) == 0 &&
		len(result.GetComputedResults()) == 0 &&
		result.GetFeatureBits() == 0 &&
		result.GetScannedRemoteBytes() == 0 &&
		result.GetScannedTotalBytes() == 0
}

var (
	clientPlan   = stage.New("proxy", "shard_query", "get_plan")
	clientFanout = stage.New("proxy", "shard_query", "fanout")
)

var clientDispatch = stage.New("proxy", "shard_query", "node_dispatch")

// executionPlan owns a branch's mutable tuning state before FilterOnly or ANN.
type executionPlan struct {
	source *types.PChannelInfoAssigned
	*viewpb.QueryPlanGroup
	WorkNodes []*viewpb.QueryPlanWorkNode
	Version   *viewpb.QueryViewVersion
	Mvcc      *viewpb.QueryPlanMVCC
}

func prepareRoute(r *routing.CandidateRoute, opts dispatchOptions) *plannedShard {
	g := r.Group
	retained := &ShardPlan{
		ShardID: r.ShardID, Version: r.Version.IntoProto(),
		Mvcc: g.Plan.MVCC, walReplica: g.Plan.WALReplica,
		WorkNodes: r.WorkNodes, Selections: r.RawNodes, ExecutionSummary: g.ExecutionSummary,
	}
	group := &viewpb.QueryPlanGroup{ClientOptimizeInfo: proto.CloneOf(g.ClientOptimizeInfo), GrowingInlineResponse: g.InlineResponse}
	switch {
	case g.SearchReq != nil:
		group.Request = &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(g.SearchReq)}
	case g.RetrieveReq != nil:
		group.Request = &viewpb.QueryPlanGroup_LegacyRetrieveRequest{LegacyRetrieveRequest: proto.CloneOf(g.RetrieveReq)}
		if agg.RequiresSelection(g.RetrieveReq.GetAggregates()) {
			retained.plannedRetrieve = g.RetrieveReq
		}
	default:
		group.Request = &viewpb.QueryPlanGroup_StatisticsRequest{StatisticsRequest: proto.CloneOf(g.StatisticsReq)}
	}
	return &plannedShard{plan: retained, opts: opts, response: &executionPlan{source: retained.walReplica, QueryPlanGroup: group, WorkNodes: r.RawNodes, Version: retained.Version, Mvcc: retained.Mvcc}}
}

func prepareAttempt(r *routing.CandidateRoute, attempt *routingAttempt, scope qnScope, alternative bool) *plannedShard {
	observation := attempt.newObservation(scope.collectionID, alternative)
	shard := prepareRoute(r, dispatchOptions{observation: observation, scope: scope})
	shard.hasDifferentReplica = alternative
	return shard
}
