package adaptor

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (w *walAdaptorImpl) GetLatestQueryPlanMVCC(ctx context.Context, vchannel string) (*viewpb.QueryPlanMVCC, error) {
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, viewerror.NewOnShutdownError("wal is on shutdown")
	}
	defer w.lifetime.Done()
	callerCtx := ctx
	ctx, done, err := w.admitQuery(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	mvcc, err := w.latestQueryPlanMVCC(ctx, vchannel)
	if errors.Is(err, context.Canceled) && callerCtx.Err() == nil && ctx.Err() != nil {
		return nil, viewerror.NewOnShutdownError("query mvcc WAL is unavailable")
	}
	return mvcc, err
}

// Seal cancels waits on this writer before draining admission for handoff.
func (w *walAdaptorImpl) admitQuery(ctx context.Context) (context.Context, func(), error) {
	if !w.writeAdmission.Enter() {
		return nil, nil, viewerror.NewNotPrimaryError("WAL writer was sealed")
	}
	owner := w.writerCtx
	if owner == nil {
		owner = w.availableCtx
	}
	ctx, cancel := contextutil.MergeContext(ctx, owner)
	return ctx, func() {
		cancel()
		w.writeAdmission.Leave()
	}, nil
}

func (w *walAdaptorImpl) latestQueryPlanMVCC(ctx context.Context, vchannel string) (*viewpb.QueryPlanMVCC, error) {
	manager := w.param.MVCCManager.QueryMVCC()
	minimum := manager.Minimum(vchannel, true)
	currentMVCC, ready := manager.Snapshot(vchannel, minimum)
	if !ready {
		channel := w.Channel()
		if channel.WALReplicaID == 0 {
			resource.Resource().TimeTickInspector().TriggerSync(channel, false)
		} else if err := w.ensureBarrier(ctx, channel, vchannel, minimum); err != nil {
			return nil, err
		}
		var err error
		currentMVCC, err = manager.WaitSnapshot(ctx, vchannel, minimum)
		if err != nil {
			if errors.Is(err, merr.ErrChannelNotFound) {
				return nil, viewerror.NewViewNotFound("query mvcc for vchannel %s is unavailable", vchannel)
			}
			return nil, err
		}
	}
	if currentMVCC.GrowingTimetick == 0 && currentMVCC.TransformingTimetick == 0 {
		return nil, viewerror.NewViewNotFound("query mvcc for vchannel %s is unavailable", vchannel)
	}
	mlog.Debug(ctx, "query view latest mvcc resolved",
		mlog.FieldVChannel(vchannel),
		mlog.Uint64("growingTimeTick", currentMVCC.GrowingTimetick),
		mlog.Uint64("transformingTimeTick", currentMVCC.TransformingTimetick),
		mlog.Uint64("minimumPrefix", minimum),
	)
	return &viewpb.QueryPlanMVCC{
		GrowingTimetick:      currentMVCC.GrowingTimetick,
		TransformingTimetick: currentMVCC.TransformingTimetick,
	}, nil
}

// A Flush can move rows from growing to sealed within one handoff window.
func requestIgnoresGrowing(req *viewpb.GetQueryPlanRequest) bool {
	switch request := req.GetRequest().(type) {
	case *viewpb.GetQueryPlanRequest_LegacyRetrieveRequest:
		return request.LegacyRetrieveRequest.GetIgnoreGrowing()
	case *viewpb.GetQueryPlanRequest_LegacySearchRequest:
		search := request.LegacySearchRequest
		if search.GetIgnoreGrowing() {
			return true
		}
		if search.GetIsAdvanced() {
			for _, sub := range search.GetSubReqs() {
				if sub != nil && !sub.GetSkip() && sub.GetIgnoreGrowing() {
					return true
				}
			}
		}
	}
	return false
}

// A disabled budget still permits immediate acquisition of a serving view.
func readWALWaitDeadline(ctx context.Context) time.Time {
	budget := readWALWaitBudget(ctx)
	return time.Now().Add(budget)
}

// Reserve at least half of the caller's remaining time for fallback and execution.
func readWALWaitBudget(ctx context.Context) time.Duration {
	cfg := paramtable.Get()
	multiplier := cfg.QueryViewCfg.ReadWaitTimeTickMultiplier.GetAsFloat()
	tickInterval := cfg.ProxyCfg.TimeTickInterval.GetAsDuration(time.Millisecond)
	if multiplier <= 0 || tickInterval <= 0 {
		return 0
	}
	configured := time.Duration(multiplier * float64(tickInterval))
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return 0
		}
		return min(configured, remaining/2)
	}
	return configured
}

func (w *walAdaptorImpl) GetQueryPlan(ctx context.Context, req *viewpb.GetQueryPlanRequest) (response *viewpb.GetQueryPlanResponse, err error) {
	readyWaitDeadline := readWALWaitDeadline(ctx)
	totalTimer := planTotal.Begin()
	defer totalTimer.EndError(&err)
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, viewerror.NewOnShutdownError("wal is on shutdown")
	}
	defer w.lifetime.Done()

	// A pending barrier must not hold WAL shutdown waiting for progress from
	// the owner that is being fenced or replaced.
	callerCtx := ctx
	ctx, done, err := w.admitQuery(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	defer func() {
		// Retiring a WAL cancels its pending waits, not the caller's request.
		// Preserve caller cancellation; otherwise let the client replan on
		// the replacement owner through the existing shutdown retry path.
		if errors.Is(err, context.Canceled) && callerCtx.Err() == nil && ctx.Err() != nil {
			response = nil
			err = viewerror.NewOnShutdownError("query plan WAL is unavailable")
		}
	}()

	planner := queryPlanner{views: w.queryViewHandler, resolve: w.resolveQueryPlanMVCC}
	if w.readSide != nil {
		planner.resources = w.readSide.readQueries
	} else if w.viewResourceManager != nil {
		planner.resources = w.viewResourceManager
	}
	response, err = planner.plan(ctx, planWait{ready: readyWaitDeadline}, req)
	if err == errLocalReadWaitTimeout {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, viewerror.NewViewNotFound("query view is not ready")
	}
	return response, err
}

var errLocalReadWaitTimeout = errors.New("local query readiness deadline expired")

// Mark only the bounded waits. Later optimizer or partition errors retain their own identity.
func readWaitError(ctx context.Context, deadline time.Time, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if !deadline.IsZero() && errors.Is(err, context.DeadlineExceeded) {
		return errLocalReadWaitTimeout
	}
	return err
}

type queryReadRuntimeProvider interface {
	GetQueryReadRuntime(qviews.QueryViewKey) (*queryresource.ReadRuntime, bool)
}

type queryPlanner struct {
	views     *snview.SNQueryViewHandler
	resolve   func(context.Context, *viewpb.GetQueryPlanRequest, string) (*viewpb.QueryPlanMVCC, error)
	resources queryReadRuntimeProvider
}

type planWait struct {
	ready, progress time.Time
}

func (p queryPlanner) plan(ctx context.Context, wait planWait, req *viewpb.GetQueryPlanRequest) (response *viewpb.GetQueryPlanResponse, err error) {
	if req == nil || req.GetShardId() == nil {
		return nil, viewerror.NewUnknownError("query plan request misses shard id")
	}
	views := p.views
	if views == nil {
		return nil, viewerror.NewViewNotFound("query view handler is unavailable")
	}

	shardID := qviews.FromProtoShardID(req.GetShardId())
	var schemaVersion int32
	switch request := req.GetRequest().(type) {
	case *viewpb.GetQueryPlanRequest_LegacySearchRequest:
		schemaVersion = request.LegacySearchRequest.GetSchemaVersion()
	case *viewpb.GetQueryPlanRequest_LegacyRetrieveRequest:
		schemaVersion = request.LegacyRetrieveRequest.GetSchemaVersion()
	}
	leaseTimer := planLease.Begin()
	opts := snview.PlanningOptions{
		WaitForReady:  true,
		BypassHandoff: req.GetBypassHandoff() || requestIgnoresGrowing(req),
		PrimaryOnly:   req.GetPrimaryOnly(),
	}
	schema := &schemaVersion
	if req.GetStatisticsRequest() != nil {
		// Layout-only compaction can change physical row counts. Statistics
		// always reads the latest view, independent of the request schema.
		schema = nil
		opts.BypassHandoff = true
	}
	lease, err := views.AcquireUpViewForPlanning(ctx, wait.ready, wait.progress, shardID, schema, opts)
	leaseTimer.End(err)
	if err != nil {
		return nil, readWaitError(ctx, wait.ready, err)
	}
	defer lease.Release()
	if req.GetStatisticsRequest() == nil && schemaVersion != lease.Meta.GetSchemaVersion() {
		return nil, viewerror.NewViewNotFound("query view schema is not ready")
	}
	if req.GetCollectionId() != 0 && lease.Meta.GetCollectionId() != req.GetCollectionId() {
		return nil, viewerror.NewViewNotFound("query view collection mismatch, expected %d, got %d", req.GetCollectionId(), lease.Meta.GetCollectionId())
	}

	// The request may carry an unknown replica ID (resolved by vchannel only);
	// the plan always echoes the actual view's shard ID so Phase 2 targets the
	// real replica.
	viewShardID := qviews.NewShardIDFromQVMeta(lease.Meta)
	views.RecordShardAccess(viewShardID)

	mvccTimer := planMVCC.Begin()
	mvcc, err := p.resolve(ctx, req, shardID.VChannel)
	mvccTimer.End(err)
	if err != nil {
		return nil, err
	}

	var skipSearch bool // Per-View pruning can also leave an empty topology. Only an optimizer skip applies to both Views.
	primary, err := p.buildPlannedQueryForLease(ctx, wait.progress, req, lease, viewShardID, mvcc, nil, &skipSearch)
	if err != nil {
		return nil, err
	}
	response = &viewpb.GetQueryPlanResponse{Primary: primary}
	if mirror := lease.Mirror; mirror != nil && mirror.Meta.GetSchemaVersion() == schemaVersion && mirror.Meta.GetCollectionId() == lease.Meta.GetCollectionId() {
		target, err := p.buildPlannedQueryForLease(ctx, wait.progress, req, mirror, viewShardID, mvcc, primary.Plan, &skipSearch)
		// Only a failure local to the mirror may fall back to the source.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if err != nil {
			mlog.Debug(ctx, "could not build mirror query plan", mlog.Err(err))
		} else {
			timeout := paramtable.Get().QueryViewCfg.MirroringLinearTimeout.GetAsDurationByParse()
			var warmupTimeoutMs int64
			if timeout > 0 {
				warmupTimeoutMs = max(int64(1), timeout.Milliseconds())
			}
			response.Mirror = &viewpb.MirrorExecution{
				Mode:            viewpb.MirrorExecution_RACE_FIRST_WIN,
				Target:          target,
				WarmupTimeoutMs: warmupTimeoutMs,
			}
			mirror.Renew()
		}
	}
	qviews.OmitUnchangedQueryPayloads(response, req)
	lease.Renew()
	return response, nil
}

func (p queryPlanner) buildPlannedQueryForLease(ctx context.Context, progressDeadline time.Time, req *viewpb.GetQueryPlanRequest, lease *snview.QueryViewLease, viewShardID qviews.ShardID, mvcc *viewpb.QueryPlanMVCC, optimizedBase *viewpb.QueryPlan, skipSearch *bool) (*viewpb.PlannedQuery, error) {
	var err error
	var readRuntime *queryresource.ReadRuntime
	key := qviews.QueryViewKey{ShardID: viewShardID, QueryViewVersion: lease.Version}
	if p.resources != nil {
		readRuntime, _ = p.resources.GetQueryReadRuntime(key)
	}
	if readRuntime == nil {
		return nil, viewerror.NewViewNotFound("query view read resources are unavailable")
	}
	runtime := readRuntime.QueryRuntime
	// Fix one MVCC and wait for the selected runtime's data visibility.
	// Query admission and schema identity come from the acquired View.
	if err := runtime.WaitMVCCVisibleUntil(ctx, progressDeadline, mvcc.GetGrowingTimetick(), mvcc.GetTransformingTimetick()); err != nil {
		return nil, readWaitError(ctx, progressDeadline, err)
	}
	plan := &viewpb.QueryPlan{
		Version: lease.Version.IntoProto(),
		ShardId: viewShardID.IntoProto(),
		Mvcc:    mvcc,
	}
	planned := &viewpb.PlannedQuery{Plan: plan}
	var partitionFiltered bool
	switch request := req.GetRequest().(type) {
	case *viewpb.GetQueryPlanRequest_StatisticsRequest:
		statistics := proto.Clone(request.StatisticsRequest).(*viewpb.StatisticsRequest)
		statistics.PartitionIds, err = runtime.ResolvePartitions(lease.Meta.GetLoadInfoVersion(), statistics.GetPartitionIds())
		if err != nil {
			return nil, err
		}
		// Count growing data while the chosen View is still leased. The returned
		// routing contains QNs only, so no second SN request is necessary.
		rows, countErr := p.views.Statistics(ctx, &viewpb.StatisticsOnViewRequest{
			ShardId: viewShardID.IntoProto(), Version: lease.Version.IntoProto(),
			Mvcc: mvcc, PartitionIds: statistics.PartitionIds,
		})
		if countErr != nil {
			return nil, countErr
		}
		planned.GrowingInlineResponse = &viewpb.GrowingInlineResponse{
			Response: &viewpb.GrowingInlineResponse_StatisticsResponse{
				StatisticsResponse: &viewpb.StatisticsOnViewResponse{RowCount: rows},
			},
		}
		plan.Request = &viewpb.QueryPlan_StatisticsRequest{StatisticsRequest: statistics}
		plan.WorkNodes, _ = buildQueryPlanWorkNodes(lease.View, queryPlanWorkNodeOptions{
			ignoreGrowing: true, partitionIDs: statistics.PartitionIds,
		})

	case *viewpb.GetQueryPlanRequest_LegacySearchRequest:
		var searchReq *internalpb.SearchRequest
		if optimizedBase != nil {
			searchReq = proto.CloneOf(optimizedBase.GetLegacySearchRequest())
		} else {
			if request.LegacySearchRequest == nil {
				return nil, viewerror.NewUnknownError("query plan request misses legacy search request")
			}
			searchReq = proto.CloneOf(request.LegacySearchRequest)
			if len(searchReq.GetPartitionIDs()) == 0 && len(req.GetPartitionIds()) > 0 {
				searchReq.PartitionIDs = append([]int64(nil), req.GetPartitionIds()...)
			}
			searchReq.PartitionIDs, err = runtime.ResolvePartitions(lease.Meta.GetLoadInfoVersion(), searchReq.GetPartitionIDs())
			if err != nil {
				return nil, err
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
					return nil, err
				}
			}
			optimizer := readRuntime.GlobalOptimizer()
			optTimer := planOptimize.Begin()
			optimization, err := optimizer.OptimizeSearch(ctx, searchReq)
			optTimer.End(err)
			if err != nil {
				return nil, err
			}
			*skipSearch = optimization.Skip
		}
		plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: searchReq}
		if !*skipSearch {
			buildTimer := planNodes.Begin()
			plan.WorkNodes, partitionFiltered = buildQueryPlanWorkNodes(lease.View, searchQueryPlanWorkNodeOptions(searchReq, runtime, mvcc))
			buildTimer.End(nil)
		}
	case *viewpb.GetQueryPlanRequest_LegacyRetrieveRequest:
		var retrieveReq *internalpb.RetrieveRequest
		if optimizedBase != nil {
			retrieveReq = proto.CloneOf(optimizedBase.GetLegacyRetrieveRequest())
		} else {
			if request.LegacyRetrieveRequest == nil {
				return nil, viewerror.NewUnknownError("query plan request misses legacy retrieve request")
			}
			retrieveReq = proto.CloneOf(request.LegacyRetrieveRequest)
			if len(retrieveReq.GetPartitionIDs()) == 0 && len(req.GetPartitionIds()) > 0 {
				retrieveReq.PartitionIDs = append([]int64(nil), req.GetPartitionIds()...)
			}
			retrieveReq.PartitionIDs, err = runtime.ResolvePartitions(lease.Meta.GetLoadInfoVersion(), retrieveReq.GetPartitionIDs())
			if err != nil {
				return nil, err
			}
			optimizer := readRuntime.GlobalOptimizer()
			optTimer := planOptimize.Begin()
			optErr := optimizer.OptimizeRetrieve(ctx, retrieveReq)
			optTimer.End(optErr)
			if err := optErr; err != nil {
				return nil, err
			}
		}
		plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: retrieveReq}
		plan.WorkNodes, partitionFiltered = buildQueryPlanWorkNodes(lease.View, queryPlanWorkNodeOptions{
			ignoreGrowing: retrieveReq.GetIgnoreGrowing(),
			partitionIDs:  retrieveReq.GetPartitionIDs(),
			runtime:       runtime,
			mvcc:          mvcc,
		})
	default:
		return nil, viewerror.NewUnknownError("query plan request misses legacy request")
	}
	if req.GetStatisticsRequest() == nil {
		summary, err := readRuntime.GlobalOptimizer().OptimizePlan(ctx, plan, lease.View)
		if err != nil {
			return nil, err
		}
		if partitionFiltered {
			if summary == nil {
				summary = &viewpb.GlobalOptimizerExecutionSummary{}
			}
			summary.Flags |= 1 << viewpb.GlobalOptimizerExecutionSummary_PrunedByPartitionFiltering
		}
		if summary != nil {
			planned.ExecutionSummary = &viewpb.ExecutionSummary{GlobalOptimizer: summary}
		}
	}
	if search := plan.GetLegacySearchRequest(); search != nil && !*skipSearch {
		planned.ClientOptimizeInfo, err = searchOptimizationInfo(plan, lease.View, readRuntime)
		if err != nil {
			return nil, err
		}
	}
	mlog.Debug(ctx, "query view plan created",
		mlog.FieldCollectionID(lease.Meta.GetCollectionId()),
		mlog.FieldVChannel(viewShardID.VChannel),
		mlog.Int64("replicaID", viewShardID.ReplicaID),
		mlog.Uint64("growingTimeTick", mvcc.GetGrowingTimetick()),
		mlog.Uint64("transformingTimeTick", mvcc.GetTransformingTimetick()),
		mlog.Int("workNodeCount", len(plan.WorkNodes)),
	)
	return planned, nil
}

var (
	planTotal    = stage.New("streamingNode", "query_plan", "total")
	planLease    = stage.New("streamingNode", "query_plan", "lease")
	planMVCC     = stage.New("streamingNode", "query_plan", "mvcc")
	planOptimize = stage.New("streamingNode", "query_plan", "global_optimize")
	planNodes    = stage.New("streamingNode", "query_plan", "build_nodes")
)

func (w *walAdaptorImpl) GetMVCCTimestamp(ctx context.Context, req *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
	if req == nil || req.GetVchannel() == "" {
		return nil, viewerror.NewUnknownError("mvcc request misses vchannel")
	}
	if w.Channel().AccessMode != types.AccessModeRW {
		return nil, viewerror.NewNotPrimaryError("wal %s is not primary", w.Channel().String())
	}
	mvcc, err := w.GetLatestQueryPlanMVCC(ctx, req.GetVchannel())
	if err != nil {
		return nil, err
	}
	return &viewpb.GetMVCCTimestampResponse{Mvcc: mvcc}, nil
}

func (w *walAdaptorImpl) resolveQueryPlanMVCC(ctx context.Context, req *viewpb.GetQueryPlanRequest, vchannel string) (*viewpb.QueryPlanMVCC, error) {
	switch mvcc := req.GetMvcc().(type) {
	case *viewpb.GetQueryPlanRequest_BarrierMvcc:
		return w.resolveBarrierMVCC(ctx, vchannel, mvcc.BarrierMvcc)
	case *viewpb.GetQueryPlanRequest_QueryPlanMvcc:
		return mvcc.QueryPlanMvcc, nil
	case *viewpb.GetQueryPlanRequest_ConsistencyLevel:
		if w.Channel().AccessMode != types.AccessModeRW {
			return nil, viewerror.NewNotPrimaryError("wal %s is not primary", w.Channel().String())
		}
		if applied, ok := w.appliedQueryPlanMVCC(req, vchannel); ok {
			return applied, nil
		}
		return w.latestQueryPlanMVCC(ctx, vchannel)
	default:
		return nil, viewerror.NewUnknownError("query plan request misses mvcc source")
	}
}

// appliedQueryPlanMVCC serves Bounded and Eventually from the prefix the local
// reader has already applied, so they never wait for a concurrent write to be
// confirmed. The caller holds a serving View, which becomes ready only after
// this reader passes every flush it contains. A reader that failed, has no
// baseline or trails the Bounded guarantee falls back to the latest snapshot.
func (w *walAdaptorImpl) appliedQueryPlanMVCC(req *viewpb.GetQueryPlanRequest, vchannel string) (*viewpb.QueryPlanMVCC, bool) {
	level := req.GetConsistencyLevel()
	if level != commonpb.ConsistencyLevel_Bounded && level != commonpb.ConsistencyLevel_Eventually {
		return nil, false
	}
	if w.readSide == nil || !w.readSide.IsAvailable() {
		return nil, false
	}
	target, _, err := roQuery{w.readSide}.parseQueryPlanMVCC(req)
	if err != nil {
		return nil, false
	}
	buffer := w.readSide.replicaBuffer
	if through := buffer.Through(); through < target {
		// An idle channel confirms later timestamps without a WAL record.
		persisted, confirmed := w.ReplicaTimeTick()
		if confirmed < target || through < persisted {
			return nil, false
		}
	}
	current, ok := buffer.QuerySnapshot(vchannel, 0)
	if !ok {
		return nil, false
	}
	return &viewpb.QueryPlanMVCC{
		GrowingTimetick:      current.GrowingTimetick,
		TransformingTimetick: current.TransformingTimetick,
	}, true
}

// ensureBarrier waits until this writer confirms every append through timetick.
func (w *walAdaptorImpl) ensureBarrier(ctx context.Context, channel types.PChannelInfo, vchannel string, timetick uint64) error {
	err := resource.Resource().TimeTickInspector().EnsureBarrier(ctx, channel, vchannel, timetick)
	if err == nil {
		return nil
	}
	if se := status.AsStreamingError(err); se.IsOnShutdown() || se.IsFenced() {
		return viewerror.NewOnShutdownError("query barrier WAL is unavailable")
	}
	return err
}

func (w *walAdaptorImpl) resolveBarrierMVCC(ctx context.Context, vchannel string, barrier uint64) (*viewpb.QueryPlanMVCC, error) {
	channel := w.Channel()
	if channel.AccessMode != types.AccessModeRW {
		return nil, viewerror.NewNotPrimaryError("query barrier requires the primary WAL")
	}
	if barrier == 0 {
		return nil, viewerror.NewUnknownError("query barrier timestamp is zero")
	}
	manager := w.param.MVCCManager.QueryMVCC()
	current, ready := manager.SnapshotAt(vchannel, barrier)
	if !ready {
		// Wait under the caller and WAL-owner context before registering
		// shared work so a future timestamp cannot block TimeTick sync.
		if err := resource.Resource().TSOAllocator().BarrierUntil(ctx, barrier); err != nil {
			return nil, err
		}
		if err := w.ensureBarrier(ctx, channel, vchannel, barrier); err != nil {
			return nil, err
		}
		if channel.WALReplicaID == 0 {
			// The legacy WAB carries a scoped barrier for both frontiers.
			return &viewpb.QueryPlanMVCC{GrowingTimetick: barrier, TransformingTimetick: barrier}, nil
		}
		// The ACK prefix now covers the requested timestamp. An idle
		// replica may have no physical record at that timestamp.
		current, ready = manager.SnapshotAt(vchannel, barrier)
	}
	// Publication precedes append. A retry can see the prefix even after
	// the append fenced this writer and before its shutdown grace expires.
	if channel.WALReplicaID != 0 && w.isFenced.Load() {
		return nil, viewerror.NewOnShutdownError("query barrier WAL is unavailable")
	}
	if !ready || (current.GrowingTimetick == 0 && current.TransformingTimetick == 0) {
		return nil, viewerror.NewViewNotFound("query mvcc for vchannel %s is unavailable", vchannel)
	}
	return &viewpb.QueryPlanMVCC{
		GrowingTimetick:      current.GrowingTimetick,
		TransformingTimetick: current.TransformingTimetick,
	}, nil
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

func searchOptimizationInfo(plan *viewpb.QueryPlan, view *viewpb.QueryViewOfShard, runtime *queryresource.ReadRuntime) (*viewpb.QueryPlanClientOptimizeInfo, error) {
	search := plan.GetLegacySearchRequest()
	if !search.GetIsAdvanced() {
		count, rows := queryPlanSealedSegmentStats(plan, view, search.GetPartitionIDs(), -1)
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
		count, rows := queryPlanSealedSegmentStats(plan, view, sub.GetPartitionIDs(), i)
		info, err := runtime.SearchOptimizationInfo(sub.GetFieldId(), count, rows)
		if err != nil {
			return nil, err
		}
		infos[i] = info
	}
	return &viewpb.QueryPlanClientOptimizeInfo{SubSearchOptimizations: infos}, nil
}

// Only partitions contributing selected segments must have complete row counts.
func queryPlanSealedSegmentStats(plan *viewpb.QueryPlan, view *viewpb.QueryViewOfShard, partitionIDs []int64, subIndex int) (uint32, []int64) {
	partitions := typeutil.NewSet(partitionIDs...)
	selectedNodes := make(map[int64]*viewpb.SegmentSelection, len(plan.GetWorkNodes()))
	for _, node := range plan.GetWorkNodes() {
		if qn := node.GetQueryNode(); qn != nil {
			selection := node.GetSegmentSelection()
			if subIndex >= 0 && len(node.GetSubSelections()) == len(plan.GetLegacySearchRequest().GetSubReqs()) {
				selection = node.GetSubSelections()[subIndex]
			}
			selectedNodes[qn.GetNodeId()] = selection
		}
	}
	var rows []int64
	var count uint32
	for _, qn := range view.GetQueryNode() {
		selection, selected := selectedNodes[qn.GetNodeId()]
		if !selected || selection.GetMode() == viewpb.SegmentSelection_None {
			continue
		}
		accepts := qviews.SegmentSelector(selection)
		for _, part := range qn.GetPartitions() {
			if partitions.Len() != 0 && !partitions.Contain(part.GetPartitionId()) {
				continue
			}
			complete := len(part.SegmentRowCounts) == len(part.SegmentIds)
			if selection.GetMode() == viewpb.SegmentSelection_All {
				count += uint32(len(part.SegmentIds))
				if complete {
					rows = append(rows, part.SegmentRowCounts...)
				}
				continue
			}
			for i, id := range part.SegmentIds {
				if accepts(id) {
					count++
					if complete {
						rows = append(rows, part.SegmentRowCounts[i])
					}
				}
			}
		}
	}
	if len(rows) != int(count) {
		rows = nil
	}
	return count, rows
}
