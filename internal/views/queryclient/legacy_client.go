package queryclient

import (
	"context"
	"sync"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient/resolver"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Client exposes QueryView query client domains.
type Client interface {
	Close()
	Legacy() LegacyClient
}

// LegacyClient returns batch results or the final ReduceStream.
// Errors are business merr errors; ViewError and StreamingError remain internal.
type LegacyClient interface {
	// Statistics uses the outer BarrierMVCC; zero selects ordinary Strong sampling.
	Statistics(ctx context.Context, collectionID int64, req *viewpb.StatisticsRequest, barrierMVCC uint64) (int64, error)

	Search(ctx context.Context, req *LegacySearchRequest) (*LegacySearchResult, error)
	Query(ctx context.Context, req *LegacyQueryRequest) (*LegacyQueryResult, error)
	MaxRetries() int
}

type LegacySearchRequest struct {
	ReturnHitLocations bool
	Req                *internalpb.SearchRequest
	// MVCC, when supplied, overrides consistency-level sampling across retries.
	MVCC *viewpb.QueryPlanMVCC
	// BarrierMVCC fixes a scalar snapshot and actively establishes WAL coverage.
	// Mutually exclusive with MVCC. Zero preserves ordinary consistency sampling.
	BarrierMVCC uint64
	// AllowStreaming is resolved by Proxy from server configuration.
	AllowStreaming bool
	// ReduceStreamChunkBytes is the server setting captured for this request.
	ReduceStreamChunkBytes int
	// Deprecated: compatibility hint for legacy callers. Proxy uses QueryRetryContext.
	RetryErrors []error
}

type LegacySearchResult struct {
	round   *hybridReceiveRound
	Hits    *SearchHitMaterialization
	Results []*internalpb.SearchResults
	Stream  searchreducestream.ReduceStream
	// SubStreams contains one final stream per Hybrid sub-search, in request order.
	SubStreams  []searchreducestream.ReduceStream
	Plans       []ShardPlan  // Initial plans; streaming consumers use GetPlans after Close.
	streamPlans []*ShardPlan // Plans replaced by pre-output shard retries.
}

// GetPlans returns the successful plans. Streaming callers must close all result
// streams first, joining receives and any shard replanning before reading them.
func (r *LegacySearchResult) GetPlans() []ShardPlan {
	if r.streamPlans == nil {
		return r.Plans
	}
	plans := make([]ShardPlan, len(r.streamPlans))
	for i, plan := range r.streamPlans {
		plans[i] = *plan
	}
	return plans
}

type LegacyQueryRequest struct {
	Req *internalpb.RetrieveRequest
	// Schema is the immutable read schema used to build Req.
	Schema *schemapb.CollectionSchema
	// MVCC fixes the read boundary across replanning; nil samples by consistency.
	MVCC *viewpb.QueryPlanMVCC
	// BarrierMVCC fixes a scalar snapshot and actively establishes WAL coverage.
	// Mutually exclusive with MVCC. Zero preserves ordinary consistency sampling.
	BarrierMVCC uint64
	// AllowStreaming is resolved by Proxy from server configuration for Queries without retained plans.
	AllowStreaming bool
	// ReduceStreamChunkBytes is the server setting captured for this request.
	ReduceStreamChunkBytes int
	// Deprecated: compatibility hint for legacy callers. Proxy uses QueryRetryContext.
	RetryErrors []error
	// Plans binds an internal requery to the original Search attempt. Non-nil
	// (including empty) never resolves a new schema, view or MVCC.
	Plans []ShardPlan
	// Candidate reads preserve each shard's planned predicate and TTL.
	PercentileCandidates bool
}

type LegacyQueryResult struct {
	Results     []*internalpb.RetrieveResults
	Stream      queryreducestream.ReduceStream
	Plans       []ShardPlan
	streamPlans []*ShardPlan // Plans replaced by pre-output shard retries; read after Close.
}

// GetPlans returns the successful plans after the result stream has been closed.
func (r *LegacyQueryResult) GetPlans() []ShardPlan {
	if r.streamPlans == nil {
		return r.Plans
	}
	plans := make([]ShardPlan, len(r.streamPlans))
	for i, plan := range r.streamPlans {
		plans[i] = *plan
	}
	return plans
}

type legacyOnlyClient struct {
	legacy *legacyClient
}

func (c *legacyOnlyClient) Close() { c.legacy.shardClient.Close() }

func (c *legacyOnlyClient) Legacy() LegacyClient {
	return c.legacy
}

type legacyClient struct {
	shardClient   *shardViewQueryClient
	shardResolver resolver.ShardResolver
}

// NewProxyViewQueryClient shares the SN planner with WAL execution. Both
// worker types use the same configuration provider and independent LB state.
func NewProxyViewQueryClient(cfg ViewQueryClientConfig, sn StreamingNodeTransport, qn QueryNodeViewQueryServiceClient, shards resolver.ShardResolver) Client {
	planner := NewSNClient(sn, cfg.SelectionConfig)
	return NewLegacyViewQueryClient(cfg, planner, NewCompositeViewQueryServiceClient(planner, qn), shards)
}

func NewLegacyViewQueryClient(
	cfg ViewQueryClientConfig,
	queryPlanClient QueryPlanClient,
	queryServiceClient ViewQueryServiceClient,
	shardResolver resolver.ShardResolver,
) Client {
	return &legacyOnlyClient{
		legacy: newLegacyClient(cfg, queryPlanClient, queryServiceClient, shardResolver),
	}
}

func newLegacyClient(
	cfg ViewQueryClientConfig,
	queryPlanClient QueryPlanClient,
	queryServiceClient ViewQueryServiceClient,
	shardResolver resolver.ShardResolver,
) *legacyClient {
	shardClient := newShardViewQueryClient(cfg.MaxRetries, queryPlanClient, queryServiceClient)
	if cfg.CircuitBreaker != nil {
		shardClient.breaker = cfg.CircuitBreaker
	}
	shardClient.queryHook = cfg.QueryHook
	shardClient.config = cfg.SelectionConfig
	shardClient.loadChecks = newCollectionLoadChecks(cfg.LoadInfoClient)
	return &legacyClient{
		shardClient:   shardClient,
		shardResolver: shardResolver,
	}
}

func (c *legacyClient) MaxRetries() int {
	// Legacy callers use this as a whole-request cap.
	if c.shardClient.maxRetries <= 0 {
		return defaultMaxWholeAttempts
	}
	return c.shardClient.maxRetries
}

func (c *legacyClient) Search(ctx context.Context, req *LegacySearchRequest) (result *LegacySearchResult, err error) {
	ctx = c.shardClient.withRetryContext(ctx)
	defer func() { err = QueryRetryContextFromContext(ctx).publicError(err) }()
	if req.ReturnHitLocations {
		// Bind sources to this attempt only. Concurrent searches share the base client.
		routes := &searchHitRoutes{client: c.shardClient.queryServiceClient}
		shard := *c.shardClient
		shard.queryServiceClient = &locationSearchClient{ViewQueryServiceClient: shard.queryServiceClient, routes: routes}
		client := *c
		client.shardClient = &shard
		c = &client
		defer func() {
			if err == nil && result != nil {
				result.Hits = NewSearchHitMaterialization(routes)
			}
		}()
	}
	if req.AllowStreaming {
		return c.searchStream(ctx, req, req.ReduceStreamChunkBytes)
	}

	vchannels, err := c.shardResolver.ResolveVChannels(ctx, req.Req.CollectionID)
	if err != nil {
		return nil, err
	}

	collector := newLegacySearchCollector()
	shardPlans := make([]ShardPlan, len(vchannels))
	if err := fanOut(ctx, len(vchannels), func(gCtx context.Context, i int) error {
		plan, err := c.shardClient.Search(gCtx, &ShardSearchRequest{
			TotalChannelNum: int32(len(vchannels)),
			VChannel:        vchannels[i],
			Req:             req.Req,
			MVCC:            req.MVCC,
			BarrierMVCC:     req.BarrierMVCC,
			Reducer:         collector,
		})
		if err != nil {
			return err
		}
		shardPlans[i] = *plan
		return nil
	}); err != nil {
		return nil, err
	}
	results, err := collector.Reduce(ctx, req.Req, shardPlans)
	if err != nil {
		return nil, err
	}
	return &LegacySearchResult{
		Results: results,
		Plans:   shardPlans,
	}, nil
}

// openVchannelStreams coordinates cancellation only until all shard streams open.
// The registered worker contexts outlive setup and are owned by their shard streams.
func openVchannelStreams[T any](ctx context.Context, count int, open func(context.Context, func(context.CancelFunc), int) (T, *ShardPlan, error), closeStream func(T)) ([]T, []ShardPlan, []*ShardPlan, error) {
	streams := make([]T, count)
	plans := make([]ShardPlan, count)
	streamPlans := make([]*ShardPlan, count)
	// setupCtx cancels shard setup on failure; worker contexts must outlive it on success.
	var mu sync.Mutex // Serializes failure with worker cancellation registration.
	var failed bool
	var cancels []context.CancelFunc // Worker cancels retained only while vchannel setup is in progress.
	// A worker registered after failure must be canceled immediately.
	register := func(cancel context.CancelFunc) {
		mu.Lock()
		defer mu.Unlock()
		if failed {
			cancel()
		} else {
			cancels = append(cancels, cancel)
		}
	}
	if err := fanOut(ctx, count, func(setupCtx context.Context, i int) error {
		stream, plan, err := open(setupCtx, register, i)
		if err != nil {
			mu.Lock()
			if !failed {
				failed = true
				for _, cancel := range cancels {
					cancel()
				}
			}
			mu.Unlock()
			return err
		}
		streams[i], plans[i], streamPlans[i] = stream, *plan, plan
		return nil
	}); err != nil {
		for _, stream := range streams {
			closeStream(stream)
		}
		return nil, nil, nil, err
	}
	return streams, plans, streamPlans, nil
}

func (c *legacyClient) searchStream(ctx context.Context, req *LegacySearchRequest, chunkBytes int) (*LegacySearchResult, error) {
	vchannels, err := c.shardResolver.ResolveVChannels(ctx, req.Req.GetCollectionID())
	if err != nil {
		return nil, err
	}

	requests := []*internalpb.SearchRequest{req.Req}
	var round *hybridReceiveRound
	if req.Req.GetIsAdvanced() {
		round = &hybridReceiveRound{}
		requests, err = viewquery.BuildSubSearchRequests(req.Req)
		if err != nil {
			return nil, err
		}
	}
	vchannelStreams, shardPlans, streamPlans, err := openVchannelStreams(ctx, len(vchannels),
		func(setupCtx context.Context, register func(context.CancelFunc), i int) ([]searchreducestream.ReduceStream, *ShardPlan, error) {
			return c.shardClient.SearchStreams(ctx, &ShardSearchRequest{
				TotalChannelNum: int32(len(vchannels)),
				VChannel:        vchannels[i],
				Req:             req.Req,
				MVCC:            req.MVCC,
				BarrierMVCC:     req.BarrierMVCC,
				wholeRetry:      len(req.RetryErrors) > 0,
				setupCtx:        setupCtx,
				registerCancel:  register,
				round:           round,
			}, chunkBytes)
		}, func(streams []searchreducestream.ReduceStream) {
			for _, stream := range streams {
				if closeErr := stream.Close(); closeErr != nil {
					mlog.Warn(ctx, "failed to close Search vchannel stream after setup failure", mlog.Err(closeErr))
				}
			}
		})
	if err != nil {
		return nil, err
	}

	finalStreams := make([]searchreducestream.ReduceStream, len(requests))
	for index, request := range requests {
		children := make([]searchreducestream.ReduceStream, len(vchannels))
		for i := range vchannels {
			children[i] = vchannelStreams[i][index]
		}
		if req.Req.GetIsAdvanced() && (req.Req.GetGroupByFieldId() > 0 || len(req.Req.GetGroupByFieldIds()) > 0 || request.GetGroupByFieldId() > 0 || len(request.GetGroupByFieldIds()) > 0) {
			finalStreams[index], err = searchreducestream.NewHybridGroupReduceStream(request, children, chunkBytes)
		} else {
			finalStreams[index], err = searchreducestream.NewReduceStream(request, children, chunkBytes)
		}
		if err != nil {
			for _, streams := range vchannelStreams {
				for _, stream := range streams {
					if closeErr := stream.Close(); closeErr != nil {
						mlog.Warn(ctx, "failed to close Search vchannel stream after reducer setup failure", mlog.Err(closeErr))
					}
				}
			}
			return nil, err
		}
	}
	for i, stream := range finalStreams {
		finalStreams[i] = &publicStream[*internalpb.SearchResults]{ReduceStream: stream, retry: QueryRetryContextFromContext(ctx), round: round}
	}
	if req.Req.GetIsAdvanced() {
		return &LegacySearchResult{round: round, SubStreams: finalStreams, Plans: shardPlans, streamPlans: streamPlans}, nil
	}
	return &LegacySearchResult{Stream: finalStreams[0], Plans: shardPlans, streamPlans: streamPlans}, nil
}

func (c *legacyClient) Query(ctx context.Context, req *LegacyQueryRequest) (result *LegacyQueryResult, err error) {
	ctx = c.shardClient.withRetryContext(ctx)
	retry := QueryRetryContextFromContext(ctx)
	if req.Plans != nil {
		result, err = c.queryRetainedPlans(ctx, req)
		// Decide from the winning failure only. A sibling disconnect must
		// not turn a terminal error or a local reduction into a retry.
		public := retry.publicError(err)
		if errors.IsAny(public, merr.ErrServiceUnavailable, merr.ErrQueryViewNotReady) &&
			retry.WorkerAttributedFailure() && !IsAllCandidatesExcluded(public) && retryableQueryError(err) {
			retry.MarkRetainedFailure()
		}
		return result, public
	}
	defer func() { err = retry.publicError(err) }()
	if req.AllowStreaming {
		return c.queryStream(ctx, req, req.ReduceStreamChunkBytes)
	}
	vchannels, err := c.shardResolver.ResolveVChannels(ctx, req.Req.CollectionID)
	if err != nil {
		return nil, err
	}

	collector := newLegacyQueryCollector()
	shardPlans := make([]ShardPlan, len(vchannels))
	if err := fanOut(ctx, len(vchannels), func(gCtx context.Context, i int) error {
		plan, err := c.shardClient.Query(gCtx, &ShardQueryRequest{
			VChannel:    vchannels[i],
			Req:         req.Req,
			Schema:      req.Schema,
			MVCC:        req.MVCC,
			BarrierMVCC: req.BarrierMVCC,
			Reducer:     collector,
		})
		if err != nil {
			return err
		}
		shardPlans[i] = *plan
		return nil
	}); err != nil {
		return nil, err
	}
	results, err := collector.Reduce(ctx, req, shardPlans)
	if err != nil {
		return nil, err
	}
	return &LegacyQueryResult{
		Results: results,
		Plans:   shardPlans,
	}, nil
}

func (c *legacyClient) queryStream(ctx context.Context, req *LegacyQueryRequest, chunkBytes int) (*LegacyQueryResult, error) {
	vchannels, err := c.shardResolver.ResolveVChannels(ctx, req.Req.GetCollectionID())
	if err != nil {
		return nil, err
	}

	vchannelStreams, shardPlans, streamPlans, err := openVchannelStreams(ctx, len(vchannels),
		func(setupCtx context.Context, register func(context.CancelFunc), i int) (queryreducestream.ReduceStream, *ShardPlan, error) {
			return c.shardClient.QueryStream(ctx, &ShardQueryRequest{
				VChannel:       vchannels[i],
				Req:            req.Req,
				Schema:         req.Schema,
				MVCC:           req.MVCC,
				BarrierMVCC:    req.BarrierMVCC,
				wholeRetry:     len(req.RetryErrors) > 0,
				setupCtx:       setupCtx,
				registerCancel: register,
			}, chunkBytes)
		}, func(stream queryreducestream.ReduceStream) {
			if stream != nil {
				if closeErr := stream.Close(); closeErr != nil {
					mlog.Warn(ctx, "failed to close Query vchannel stream after setup failure", mlog.Err(closeErr))
				}
			}
		})
	if err != nil {
		return nil, err
	}

	finalStream, err := queryreducestream.NewReduceStream(ctx, req.Req, req.Schema, vchannelStreams, chunkBytes)
	if err != nil {
		for _, stream := range vchannelStreams {
			if closeErr := stream.Close(); closeErr != nil {
				mlog.Warn(ctx, "failed to close Query vchannel stream after reducer setup failure", mlog.Err(closeErr))
			}
		}
		return nil, err
	}
	return &LegacyQueryResult{Stream: &publicStream[*internalpb.RetrieveResults]{ReduceStream: finalStream, retry: QueryRetryContextFromContext(ctx)}, Plans: shardPlans, streamPlans: streamPlans}, nil
}

type legacySearchCollector struct {
	mu      sync.Mutex
	results map[string][]*internalpb.SearchResults
}

func newLegacySearchCollector() *legacySearchCollector {
	return &legacySearchCollector{
		results: make(map[string][]*internalpb.SearchResults),
	}
}

func (c *legacySearchCollector) Add(shardID qviews.ShardID, resp *viewpb.SearchOnViewResponse) error {
	result := resp.GetLegacyResults()
	if result == nil {
		return merr.WrapErrServiceInternalMsg("missing legacy search result for shard %s", shardID.String())
	}
	if !merr.Ok(result.GetStatus()) {
		return merr.Error(result.GetStatus())
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.results[shardID.String()] = append(c.results[shardID.String()], result)
	return nil
}

func (c *legacySearchCollector) ResetShard(shardID qviews.ShardID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.results, shardID.String())
}

func (c *legacySearchCollector) Finish() (*internalpb.SearchResults, error) {
	return nil, merr.WrapErrServiceInternalMsg("legacy search collector does not reduce results")
}

type legacyQueryCollector struct {
	mu      sync.Mutex
	results map[string][]*internalpb.RetrieveResults
}

func newLegacyQueryCollector() *legacyQueryCollector {
	return &legacyQueryCollector{
		results: make(map[string][]*internalpb.RetrieveResults),
	}
}

func (c *legacyQueryCollector) Add(shardID qviews.ShardID, resp *viewpb.QueryOnViewResponse) error {
	result := resp.GetLegacyResults()
	if result == nil {
		return merr.WrapErrServiceInternalMsg("missing legacy query result for shard %s", shardID.String())
	}
	if !merr.Ok(result.GetStatus()) {
		return merr.Error(result.GetStatus())
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.results[shardID.String()] = append(c.results[shardID.String()], result)
	return nil
}

func (c *legacyQueryCollector) ResetShard(shardID qviews.ShardID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.results, shardID.String())
}

func (c *legacyQueryCollector) Finish() (*internalpb.RetrieveResults, error) {
	return nil, merr.WrapErrServiceInternalMsg("legacy query collector does not reduce results")
}

// Requery failure aborts the whole parent operation. Retrying Phase 1 here would
// mix its old reduced search results with a new schema or data snapshot.
func (c *legacyClient) queryRetainedPlans(ctx context.Context, req *LegacyQueryRequest) (*LegacyQueryResult, error) {
	bases := make([]*internalpb.RetrieveRequest, len(req.Plans))
	for i, plan := range req.Plans {
		if len(plan.WorkNodes) == 0 {
			continue
		}
		base, err := req.retainedRequest(plan)
		if err != nil {
			return nil, err
		}
		bases[i] = base
	}
	collector := newLegacyQueryCollector()
	if err := fanOut(ctx, len(req.Plans), func(ctx context.Context, i int) error {
		base, plan := bases[i], req.Plans[i]
		if len(plan.WorkNodes) == 0 {
			return nil
		}
		_, changed := c.shardClient.queryServiceClient.UnavailableQueryNodes()
		// A pinned refill observes failures but never filters or replans.
		ctx = context.WithValue(ctx, routingAttemptKey{}, &routingAttempt{pickerChanged: changed, collectionID: req.Req.GetCollectionID(), hasDifferentReplica: plan.hasDifferentReplica})

		return fanOut(ctx, len(plan.WorkNodes), func(executionCtx context.Context, index int) error {
			node := plan.WorkNodes[index]
			request := proto.Clone(base).(*internalpb.RetrieveRequest)
			request.MvccTimestamp = legacyMVCCForNode(plan.Mvcc, node)
			response, err := c.shardClient.queryServiceClient.QueryOnView(executionCtx, targetNode(node, plan.walReplica), &viewpb.QueryOnViewRequest{
				SegmentSelection: qviews.WorkNodeSelection(plan.Selections, node).GetSegmentSelection(),
				LegacyReq:        request, ShardId: plan.ShardID.IntoProto(), Version: plan.Version, Mvcc: plan.Mvcc,
			})
			if err != nil {
				return err
			}
			if !request.GetCollectQueryReadUsage() && isEmptySuccessfulQueryResponse(response) {
				return nil
			}
			return collector.Add(plan.ShardID, response)
		})
	}); err != nil {
		return nil, err
	}
	results, err := collector.Reduce(ctx, req, req.Plans)
	if err != nil {
		return nil, err
	}
	return &LegacyQueryResult{Results: results, Plans: req.Plans}, nil
}

// Prepare the worker payload before dispatch so a failed decode cannot leave
// workers from another shard running. Search refills already contain a PK plan.
func (req *LegacyQueryRequest) retainedRequest(plan ShardPlan) (*internalpb.RetrieveRequest, error) {
	if !req.PercentileCandidates {
		return req.Req, nil
	}
	if plan.plannedRetrieve == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing planned percentile request")
	}
	base := proto.Clone(plan.plannedRetrieve).(*internalpb.RetrieveRequest)
	expr := &planpb.PlanNode{}
	if err := proto.Unmarshal(base.SerializedExprPlan, expr); err != nil {
		return nil, merr.Wrap(err, "decode retained percentile plan")
	}
	query := expr.GetQuery()
	query.Aggregates = req.Req.Aggregates
	query.OrderByFields = nil
	query.Limit = -1
	payload, err := proto.Marshal(expr)
	if err != nil {
		return nil, err
	}
	base.SerializedExprPlan = payload
	base.Aggregates = query.Aggregates
	base.OrderByFields = nil
	base.Limit = -1
	return base, nil
}
