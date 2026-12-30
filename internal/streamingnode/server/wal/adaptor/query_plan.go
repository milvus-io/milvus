package adaptor

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview/candidate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

var (
	planTotal    = stage.New("streamingNode", "query_plan", "total")
	planMVCC     = stage.New("streamingNode", "query_plan", "mvcc")
	planOptimize = stage.New("streamingNode", "query_plan", "global_optimize")
	planNodes    = stage.New("streamingNode", "query_plan", "build_nodes")
)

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
		PrimaryOnly:  req.GetPrimaryOnly(),
		TargetOnly:   req.GetStatisticsRequest() != nil || requestIgnoresGrowing(req),
		Exclusions:   qviews.NewQueryRoutingExclusions(req.GetVchannel(), req.GetRoutingConstraints()),
	}
	if req.GetStatisticsRequest() == nil {
		schemaVersion := req.GetLegacySearchRequest().GetSchemaVersion()
		if retrieve := req.GetLegacyRetrieveRequest(); retrieve != nil {
			schemaVersion = retrieve.GetSchemaVersion()
		}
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
