package adaptor

import (
	"context"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview/candidate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/util/shallowcopy"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/optimizer"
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
		resource.Resource().TimeTickInspector().TriggerSync(w.Channel(), w.readSide != nil)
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

func (p queryPlanner) plan(ctx context.Context, wait planWait, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
	if req.GetVchannel() == "" {
		return nil, viewerror.NewUnknownError("query plan request misses vchannel")
	}
	views := p.views
	if views == nil {
		return nil, viewerror.NewViewNotFound("query view handler is unavailable")
	}

	route := candidate.RouteRequest{
		WaitForReady: true,
		VChannel:     req.GetVchannel(),
		PartitionIDs: req.GetPartitionIds(),
		PrimaryOnly:  req.GetPrimaryOnly(),
		TargetOnly:   req.GetStatisticsRequest() != nil || requestIgnoresGrowing(req),
		Exclusions:   qviews.NewQueryRoutingExclusions(req.GetVchannel(), req.GetRoutingConstraints()),
	}
	var schemaVersion int32
	switch request := req.GetRequest().(type) {
	case *viewpb.GetQueryPlanRequest_LegacySearchRequest:
		schemaVersion = request.LegacySearchRequest.GetSchemaVersion()
		if ids := request.LegacySearchRequest.GetPartitionIDs(); len(ids) > 0 {
			route.PartitionIDs = ids
		}
	case *viewpb.GetQueryPlanRequest_LegacyRetrieveRequest:
		schemaVersion = request.LegacyRetrieveRequest.GetSchemaVersion()
		if ids := request.LegacyRetrieveRequest.GetPartitionIDs(); len(ids) > 0 {
			route.PartitionIDs = ids
		}
	case *viewpb.GetQueryPlanRequest_StatisticsRequest:
		route.PartitionIDs = request.StatisticsRequest.GetPartitionIds()
	}
	if req.GetStatisticsRequest() == nil {
		route.SchemaVersion = &schemaVersion
	}

	rotate := true
	for {
		snap, err := candidate.Scan(ctx, views, route, rotate)
		if err != nil {
			return nil, err
		}
		rotate = false
		if snap.Changed() {
			continue
		}
		if len(snap.Replicas) == 0 {
			if err := snap.Wait(ctx, wait.ready, wait.progress, route); err != nil {
				return nil, readWaitError(ctx, wait.ready, err)
			}
			continue
		}
		response, err := p.buildCandidates(ctx, wait.progress, req, route, snap)
		if err != nil || response != nil {
			return response, err
		}
	}
}

func (p queryPlanner) runtimeFor(ctx context.Context, progressDeadline time.Time, id qviews.ShardID, lease *snview.QueryViewLease, mvcc *viewpb.QueryPlanMVCC) (*queryresource.ReadRuntime, error) {
	var readRuntime *queryresource.ReadRuntime
	key := qviews.QueryViewKey{ShardID: id, QueryViewVersion: lease.Version}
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
	return readRuntime, nil
}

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

var (
	planTotal    = stage.New("streamingNode", "query_plan", "total")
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
		return w.latestQueryPlanMVCC(ctx, vchannel)
	default:
		return nil, viewerror.NewUnknownError("query plan request misses mvcc source")
	}
}

func (w *walAdaptorImpl) resolveBarrierMVCC(ctx context.Context, vchannel string, barrier uint64) (*viewpb.QueryPlanMVCC, error) {
	if w.Channel().AccessMode != types.AccessModeRW {
		return nil, viewerror.NewNotPrimaryError("query barrier requires the primary WAL")
	}
	if barrier == 0 {
		return nil, viewerror.NewUnknownError("query barrier timestamp is zero")
	}
	current, ready := w.param.MVCCManager.QueryMVCC().SnapshotAt(vchannel, barrier)
	if ready {
		if current.GrowingTimetick == 0 && current.TransformingTimetick == 0 {
			return nil, viewerror.NewViewNotFound("query mvcc for vchannel %s is unavailable", vchannel)
		}
		return &viewpb.QueryPlanMVCC{
			GrowingTimetick:      current.GrowingTimetick,
			TransformingTimetick: current.TransformingTimetick,
		}, nil
	}
	// Wait for the allocator before registering shared sync work. An
	// unallocated future timestamp must only hold this request, not the
	// PChannel's ordinary or persisted TimeTick sync. GetQueryPlan merges
	// caller and WAL-owner cancellation into ctx; keep the requested B intact.
	if err := resource.Resource().TSOAllocator().BarrierUntil(ctx, barrier); err != nil {
		return nil, err
	}
	if err := resource.Resource().TimeTickInspector().EnsureBarrier(ctx, w.Channel(), vchannel, barrier); err != nil {
		if se := status.AsStreamingError(err); se.IsOnShutdown() || se.IsFenced() {
			return nil, viewerror.NewOnShutdownError("query barrier WAL is unavailable")
		}
		return nil, err
	}
	return &viewpb.QueryPlanMVCC{GrowingTimetick: barrier, TransformingTimetick: barrier}, nil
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

const maxPlanReplicas = 4

type stagedGroup struct {
	wire    *viewpb.QueryPlanGroup
	pruning *optimizer.PlanPruningResult
	runtime *queryresource.ReadRuntime
	rows    map[int64]int64
	pairs   int
}

type stagedRoute struct {
	route     *viewpb.ReplicaRoute
	candidate candidate.Candidate
}

// A partial build has exactly one owner, including during a concurrent retirement.
type candidatePlanSet struct {
	pins map[*viewpb.ReplicaRoute]*snview.QueryViewLease
}

func (set candidatePlanSet) discard(r *viewpb.ReplicaRoute) {
	set.pins[r].Release()
	delete(set.pins, r)
}

func (set candidatePlanSet) release() {
	for _, l := range set.pins {
		l.Release()
	}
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

// Groups own the messages changed by payload omission. Large immutable fields
// can be shared until the response is marshaled.
func newPlanGroup(template *viewpb.QueryPlanGroup, dv qviews.DataVersion) *viewpb.QueryPlanGroup {
	group := &viewpb.QueryPlanGroup{DataVersion: dv.IntoProto(), LoadInfoVersion: template.LoadInfoVersion}
	switch req := template.Request.(type) {
	case *viewpb.QueryPlanGroup_LegacySearchRequest:
		search := shallowcopy.Message(req.LegacySearchRequest)
		search.SubReqs = slices.Clone(search.SubReqs)
		for i, sub := range search.SubReqs {
			if sub != nil {
				search.SubReqs[i] = shallowcopy.Message(sub)
			}
		}
		group.Request = &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: search}
	case *viewpb.QueryPlanGroup_LegacyRetrieveRequest:
		group.Request = &viewpb.QueryPlanGroup_LegacyRetrieveRequest{LegacyRetrieveRequest: shallowcopy.Message(req.LegacyRetrieveRequest)}
	case *viewpb.QueryPlanGroup_StatisticsRequest:
		group.Request = &viewpb.QueryPlanGroup_StatisticsRequest{StatisticsRequest: shallowcopy.Message(req.StatisticsRequest)}
	}
	return group
}

// Higher generations take priority. Use rotation order only within a generation.
func groupCandidates(snap *candidate.Snapshot) ([]qviews.DataVersion, map[qviews.DataVersion][]stagedRoute) {
	byDV := make(map[qviews.DataVersion][]stagedRoute)
	var versions []qviews.DataVersion
	for _, c := range snap.Replicas {
		for _, v := range []*qviews.QueryViewVersion{c.Target, c.HandoffSource} {
			if v == nil {
				continue
			}
			dv := v.DataVersion
			if _, ok := byDV[dv]; !ok {
				versions = append(versions, dv)
			}
			byDV[dv] = append(byDV[dv], stagedRoute{candidate: c, route: &viewpb.ReplicaRoute{ReplicaId: c.ShardID.ReplicaID, QueryVersion: v.QueryVersion}})
		}
	}
	slices.SortFunc(versions, func(a, b qviews.DataVersion) int {
		if a.GT(b) {
			return -1
		}
		if a == b {
			return 0
		}
		return 1
	})
	return versions, byDV
}

func (p queryPlanner) buildCandidates(ctx context.Context, progressDeadline time.Time, req *viewpb.GetQueryPlanRequest, route candidate.RouteRequest, snap *candidate.Snapshot) (*viewpb.GetQueryPlanResponse, error) {
	set := candidatePlanSet{pins: make(map[*viewpb.ReplicaRoute]*snview.QueryViewLease)}
	defer set.release()
	versions, byDV := groupCandidates(snap)
	var mvcc *viewpb.QueryPlanMVCC
	var optimized *viewpb.QueryPlanGroup
	var skip bool
	var groups []*stagedGroup
	latest := make(map[int64]bool)
	var unavailable error
	for _, dv := range versions {
		g := &stagedGroup{rows: make(map[int64]int64)}
		seen := make(map[int64]bool)
		for _, item := range byDV[dv] {
			c, r := item.candidate, item.route
			id := c.ShardID
			v := qviews.QueryViewVersion{DataVersion: dv, QueryVersion: r.QueryVersion}
			if !latest[r.ReplicaId] && !seen[r.ReplicaId] && len(latest)+len(seen) >= maxPlanReplicas {
				continue
			}
			if len(latest) >= 2 && !latest[r.ReplicaId] && len(groups) > 0 {
				continue
			}
			lease, err := p.views.PinView(ctx, id, v, false)
			if err != nil {
				if ve := viewerror.AsViewError(err); ve.IsViewInvalidated() || ve.IsViewNotFound() {
					return nil, nil
				}
				return nil, err
			}
			set.pins[r] = lease
			if req.CollectionId != 0 && lease.Meta.CollectionId != req.CollectionId {
				return nil, viewerror.NewViewNotFound("query view collection mismatch, expected %d, got %d", req.CollectionId, lease.Meta.CollectionId)
			}
			if route.SchemaVersion != nil && *route.SchemaVersion != lease.Meta.SchemaVersion {
				return nil, viewerror.NewSchemaMismatch("requested schema %d, selected schema %d", *route.SchemaVersion, lease.Meta.SchemaVersion)
			}
			if snap.Changed() {
				return nil, nil
			}
			if mvcc == nil {
				timer := planMVCC.Begin()
				mvcc, err = p.resolve(ctx, req, route.VChannel)
				timer.End(err)
				if err != nil {
					return nil, err
				}
				if mvcc == nil {
					return nil, viewerror.NewUnknownError("missing query MVCC")
				}
			}
			rt, err := p.runtimeFor(ctx, progressDeadline, id, lease, mvcc)
			if err != nil {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if viewerror.AsViewError(err).IsOnShutdown() {
					return nil, err
				}
				unavailable = err
				set.discard(r)
				continue
			}
			if optimized == nil {
				optimized, skip, err = optimizeRequest(ctx, req, lease, rt)
				if err != nil {
					return nil, err
				}
			}
			if g.wire == nil {
				g.wire = newPlanGroup(optimized, dv)
			}
			r.WorkNodes, err = g.project(ctx, lease, rt, mvcc, skip)
			if err != nil {
				return nil, err
			}
			if route.Exclusions.ExcludesRoute(route.VChannel, dv, r) {
				set.discard(r)
				continue
			}
			if !latest[r.ReplicaId] {
				seen[r.ReplicaId] = true
			}
			if v != *c.Target && latest[r.ReplicaId] {
				g.pairs++
			}
			if g.runtime == nil {
				g.runtime = rt
			}
			g.wire.Routes = append(g.wire.Routes, r)
		}
		if g.wire == nil || len(g.wire.Routes) == 0 {
			continue
		}
		if len(groups) == 0 {
			latest = seen
		}

		groups = append(groups, g)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if snap.Changed() {
		return nil, nil
	}
	if len(groups) == 0 {
		if unavailable != nil {
			return nil, unavailable
		}
		return nil, viewerror.NewAllCandidatesExcluded()
	}
	if len(groups) > 2 {
		best := groups[1]
		for _, other := range groups[2:] {
			if other.pairs > best.pairs {
				best = other
			}
		}
		for _, other := range groups[1:] {
			if other != best {
				for _, r := range other.wire.Routes {
					set.discard(r)
				}
			}
		}
		groups = []*stagedGroup{groups[0], best}
	}
	return p.finalizeCandidates(ctx, req, route, snap, set, groups, mvcc, skip)
}

// Only a completely built and still-current response can advance a window,
// extend leases or contribute feedback.
func (p queryPlanner) finalizeCandidates(ctx context.Context, req *viewpb.GetQueryPlanRequest, route candidate.RouteRequest, snap *candidate.Snapshot, set candidatePlanSet, groups []*stagedGroup, mvcc *viewpb.QueryPlanMVCC, skip bool) (*viewpb.GetQueryPlanResponse, error) {
	response := &viewpb.GetQueryPlanResponse{Mvcc: mvcc}
	emitted := make(map[int64][]*viewpb.ReplicaRoute)
	var replicas []int64
	for _, g := range groups {
		if err := p.finishGroup(ctx, g, mvcc, set, skip); err != nil {
			return nil, err
		}
		response.Groups = append(response.Groups, g.wire)
		for _, r := range g.wire.Routes {
			if len(emitted[r.ReplicaId]) == 0 {
				replicas = append(replicas, r.ReplicaId)
			}
			emitted[r.ReplicaId] = append(emitted[r.ReplicaId], r)
		}
	}
	qviews.OmitUnchangedQueryPayloads(response, req)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if snap.Changed() {
		return nil, nil
	}
	for _, c := range snap.Replicas {
		routes := emitted[c.ShardID.ReplicaID]
		if len(routes) == 2 {
			target, source := routes[0], routes[1]
			target.Dispatch = &viewpb.RouteDispatch{Weight: c.TargetWeight}
			source.Dispatch = &viewpb.RouteDispatch{Weight: 1 - c.TargetWeight}
			if !route.TargetOnly && !route.PrimaryOnly && c.AdvanceMirror != nil && c.AdvanceMirror() {
				target.Dispatch.Mirror = true
				timeout := paramtable.Get().QueryViewCfg.MirroringLinearTimeout.GetAsDurationByParse()
				if timeout > 0 {
					target.Dispatch.WarmupTimeoutMs = max(int64(1), timeout.Milliseconds())
				}
			}
		}
		for _, r := range routes {
			set.pins[r].Renew()
		}
	}
	p.views.RecordShardAccess(qviews.ShardID{VChannel: route.VChannel, ReplicaID: replicas[rand.IntN(len(replicas))]})
	return response, nil
}

func (p queryPlanner) finishGroup(ctx context.Context, g *stagedGroup, mvcc *viewpb.QueryPlanMVCC, set candidatePlanSet, skip bool) error {
	if statistics := g.wire.GetStatisticsRequest(); statistics != nil {
		lease := set.pins[g.wire.Routes[0]]
		rows, err := p.views.Statistics(ctx, &viewpb.StatisticsOnViewRequest{ShardId: qviews.NewShardIDFromQVMeta(lease.Meta).IntoProto(), Version: lease.Version.IntoProto(), Mvcc: mvcc, PartitionIds: statistics.PartitionIds})
		if err != nil {
			return err
		}
		g.wire.GrowingInlineResponse = &viewpb.GrowingInlineResponse{Response: &viewpb.GrowingInlineResponse_StatisticsResponse{StatisticsResponse: &viewpb.StatisticsOnViewResponse{RowCount: rows}}}
	}
	if !skip && g.wire.GetLegacySearchRequest() != nil {
		info, err := searchOptimizationInfo(g.wire, g.pruning, g.rows, g.runtime)
		if err != nil {
			return err
		}
		g.wire.ClientOptimizeInfo = info
	}
	return nil
}
