package queryclient

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/resolver"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type searchScanRequest struct {
	Req *internalpb.SearchRequest
	// MVCC, when supplied, overrides consistency-level sampling across retries.
	MVCC *viewpb.QueryPlanMVCC
	// BarrierMVCC fixes a scalar snapshot and actively establishes WAL coverage.
	// Mutually exclusive with MVCC. Zero preserves ordinary consistency sampling.
	BarrierMVCC uint64
	// The compiler freezes the scan mode and chunk size for this attempt.
	AllowStreaming bool
	// ReduceStreamChunkBytes is the server setting captured for this request.
	ReduceStreamChunkBytes int
	// RetryErrors retain failed workers from earlier stream rebuilds.
	RetryErrors []error
}

type searchScanResult struct {
	Results []*internalpb.SearchResults
	Stream  searchreducestream.ReduceStream
	// SubStreams contains one final stream per Hybrid sub-search, in request order.
	SubStreams  []searchreducestream.ReduceStream
	Plans       []frame.ShardPlan  // Initial plans; streaming consumers use GetPlans after Close.
	streamPlans []*frame.ShardPlan // Plans replaced by pre-output shard retries.
}

// GetPlans returns the successful plans. Streaming callers must close all result
// streams first, joining receives and any shard replanning before reading them.
func (r *searchScanResult) GetPlans() []frame.ShardPlan {
	return finalShardPlans(r.Plans, r.streamPlans)
}

type queryScanRequest struct {
	Req *internalpb.RetrieveRequest
	// Schema is the immutable read schema used to build Req.
	Schema *schemapb.CollectionSchema
	// MVCC fixes the read boundary across replanning; nil samples by consistency.
	MVCC *viewpb.QueryPlanMVCC
	// BarrierMVCC fixes a scalar snapshot and actively establishes WAL coverage.
	// Mutually exclusive with MVCC. Zero preserves ordinary consistency sampling.
	BarrierMVCC uint64
	// The compiler selects streaming only for eligible non-retained reads.
	AllowStreaming bool
	// ReduceStreamChunkBytes is the server setting captured for this request.
	ReduceStreamChunkBytes int
	// RetryErrors retain failed workers from earlier stream rebuilds.
	RetryErrors []error
	// Plans binds an internal requery to the original Search attempt. Non-nil
	// (including empty) never resolves a new schema, view or MVCC.
	Plans []frame.ShardPlan
	// Candidate reads preserve each shard's planned predicate and TTL.
	PercentileCandidates bool
}

type queryScanResult struct {
	Results     []*internalpb.RetrieveResults
	Stream      queryreducestream.ReduceStream
	Plans       []frame.ShardPlan
	streamPlans []*frame.ShardPlan // Plans replaced by pre-output shard retries; read after Close.
}

// GetPlans returns the successful plans after the result stream has been closed.
func (r *queryScanResult) GetPlans() []frame.ShardPlan {
	return finalShardPlans(r.Plans, r.streamPlans)
}

func finalShardPlans(initial []frame.ShardPlan, streamPlans []*frame.ShardPlan) []frame.ShardPlan {
	if streamPlans == nil {
		return initial
	}
	plans := make([]frame.ShardPlan, len(streamPlans))
	for i, plan := range streamPlans {
		plans[i] = *plan
	}
	return plans
}

// shardScanner fans a compiled read out across VChannels. Batch and stream
// execution share the same per-shard router and retry budget.
type shardScanner struct {
	shardClient   *shardViewQueryClient
	shardResolver resolver.ShardResolver
	loadInfo      LoadInfoClient
}

func (c *shardScanner) hasAvailableReplicas(ctx context.Context, vchannels []string) (bool, error) {
	for _, channel := range vchannels {
		route, err := c.shardClient.replicas.route(channel)
		if err != nil {
			return false, ToMilvusError(err)
		}
		available, err := route.hasAvailableReplica(ctx)
		if err != nil || !available {
			return false, err
		}
	}
	return true, nil
}

func newShardScanner(
	cfg ViewQueryClientConfig,
	queryPlanClient QueryPlanClient,
	queryServiceClient ViewQueryServiceClient,
	shardResolver resolver.ShardResolver,
) *shardScanner {
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = defaultMaxRetries
	}
	shardClient := newShardViewQueryClient(cfg.MaxRetries, queryPlanClient, queryServiceClient)
	shardClient.queryHook = cfg.QueryHook
	shardClient.selectionConfig = cfg.ReplicaSelection
	shardClient.loadChecks = newCollectionLoadChecks(cfg.LoadInfoClient)
	return &shardScanner{
		shardClient:   shardClient,
		shardResolver: shardResolver,
		loadInfo:      cfg.LoadInfoClient,
	}
}

func (c *shardScanner) MaxRetries() int {
	return c.shardClient.maxRetries
}

func (c *shardScanner) scanSearch(ctx context.Context, req *searchScanRequest) (*searchScanResult, error) {
	if req.AllowStreaming {
		c.shardClient.selection.maybeCleanup(time.Now())
		return c.searchStream(ctx, req, req.ReduceStreamChunkBytes)
	}

	vchannels, err := c.shardResolver.ResolveVChannels(ctx, req.Req.CollectionID)
	if err != nil {
		return nil, err
	}

	collector := newShardSearchCollector()
	shardPlans := make([]frame.ShardPlan, len(vchannels))
	g, gCtx := errgroup.WithContext(ctx)
	for i := range vchannels {
		i := i
		g.Go(func() error {
			plan, err := c.shardClient.Search(gCtx, &shardSearchRequest{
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
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	results, err := collector.Reduce(ctx, req.Req, shardPlans)
	if err != nil {
		return nil, err
	}
	return &searchScanResult{
		Results: results,
		Plans:   shardPlans,
	}, nil
}

// openVchannelStreams coordinates cancellation only until all shard streams open.
// The registered worker contexts outlive setup and are owned by their shard streams.
func openVchannelStreams[T any](ctx context.Context, count int, open func(context.Context, func(context.CancelFunc), int) (T, *frame.ShardPlan, error), closeStream func(T)) ([]T, []frame.ShardPlan, []*frame.ShardPlan, error) {
	streams := make([]T, count)
	plans := make([]frame.ShardPlan, count)
	streamPlans := make([]*frame.ShardPlan, count)
	// setupCtx cancels shard setup on failure; worker contexts must outlive it on success.
	group, setupCtx := errgroup.WithContext(ctx)
	var mu sync.Mutex                // Serializes failure with worker cancellation registration.
	var firstErr error               // Preserves the initiating error instead of a sibling's cancellation.
	var cancels []context.CancelFunc // Worker cancels retained only while vchannel setup is in progress.
	// A worker registered after failure must be canceled immediately.
	register := func(cancel context.CancelFunc) {
		mu.Lock()
		defer mu.Unlock()
		if firstErr != nil {
			cancel()
		} else {
			cancels = append(cancels, cancel)
		}
	}
	for i := 0; i < count; i++ {
		i := i
		group.Go(func() error {
			stream, plan, err := open(setupCtx, register, i)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
					for _, cancel := range cancels {
						cancel()
					}
				}
				mu.Unlock()
				return err
			}
			streams[i], plans[i], streamPlans[i] = stream, *plan, plan
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		for _, stream := range streams {
			closeStream(stream)
		}
		return nil, nil, nil, firstErr
	}
	return streams, plans, streamPlans, nil
}

func (c *shardScanner) searchStream(ctx context.Context, req *searchScanRequest, chunkBytes int) (*searchScanResult, error) {
	vchannels, err := c.shardResolver.ResolveVChannels(ctx, req.Req.GetCollectionID())
	if err != nil {
		return nil, err
	}

	requests := []*internalpb.SearchRequest{req.Req}
	if req.Req.GetIsAdvanced() {
		requests, err = viewquery.BuildSubSearchRequests(req.Req)
		if err != nil {
			return nil, err
		}
	}
	vchannelStreams, shardPlans, streamPlans, err := openVchannelStreams(ctx, len(vchannels),
		func(setupCtx context.Context, register func(context.CancelFunc), i int) ([]searchreducestream.ReduceStream, *frame.ShardPlan, error) {
			return c.shardClient.SearchStreams(ctx, &shardSearchRequest{
				TotalChannelNum: int32(len(vchannels)),
				VChannel:        vchannels[i],
				Req:             req.Req,
				MVCC:            req.MVCC,
				BarrierMVCC:     req.BarrierMVCC,
				retryErrors:     req.RetryErrors,
				setupCtx:        setupCtx,
				registerCancel:  register,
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
	if req.Req.GetIsAdvanced() {
		return &searchScanResult{SubStreams: finalStreams, Plans: shardPlans, streamPlans: streamPlans}, nil
	}
	return &searchScanResult{Stream: finalStreams[0], Plans: shardPlans, streamPlans: streamPlans}, nil
}

func (c *shardScanner) scanQuery(ctx context.Context, req *queryScanRequest) (*queryScanResult, error) {
	if req.Plans != nil {
		return c.queryRetainedPlans(ctx, req)
	}
	if req.AllowStreaming {
		c.shardClient.selection.maybeCleanup(time.Now())
		return c.queryStream(ctx, req, req.ReduceStreamChunkBytes)
	}
	vchannels, err := c.shardResolver.ResolveVChannels(ctx, req.Req.CollectionID)
	if err != nil {
		return nil, err
	}

	collector := newShardQueryCollector()
	shardPlans := make([]frame.ShardPlan, len(vchannels))
	g, gCtx := errgroup.WithContext(ctx)
	for i := range vchannels {
		i := i
		g.Go(func() error {
			plan, err := c.shardClient.Query(gCtx, &shardQueryRequest{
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
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	results, err := collector.Reduce(ctx, req, shardPlans)
	if err != nil {
		return nil, err
	}
	return &queryScanResult{
		Results: results,
		Plans:   shardPlans,
	}, nil
}

func (c *shardScanner) queryStream(ctx context.Context, req *queryScanRequest, chunkBytes int) (*queryScanResult, error) {
	vchannels, err := c.shardResolver.ResolveVChannels(ctx, req.Req.GetCollectionID())
	if err != nil {
		return nil, err
	}

	vchannelStreams, shardPlans, streamPlans, err := openVchannelStreams(ctx, len(vchannels),
		func(setupCtx context.Context, register func(context.CancelFunc), i int) (queryreducestream.ReduceStream, *frame.ShardPlan, error) {
			return c.shardClient.QueryStream(ctx, &shardQueryRequest{
				VChannel:       vchannels[i],
				Req:            req.Req,
				Schema:         req.Schema,
				MVCC:           req.MVCC,
				BarrierMVCC:    req.BarrierMVCC,
				retryErrors:    req.RetryErrors,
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

	finalStream, err := queryreducestream.NewReduceStream(req.Req, req.Schema, vchannelStreams, chunkBytes)
	if err != nil {
		for _, stream := range vchannelStreams {
			if closeErr := stream.Close(); closeErr != nil {
				mlog.Warn(ctx, "failed to close Query vchannel stream after reducer setup failure", mlog.Err(closeErr))
			}
		}
		return nil, err
	}
	return &queryScanResult{Stream: finalStream, Plans: shardPlans, streamPlans: streamPlans}, nil
}

type shardSearchCollector struct {
	mu      sync.Mutex
	results map[string][]*internalpb.SearchResults
}

func newShardSearchCollector() *shardSearchCollector {
	return &shardSearchCollector{
		results: make(map[string][]*internalpb.SearchResults),
	}
}

func (c *shardSearchCollector) Add(shardID qviews.ShardID, resp *viewpb.SearchOnViewResponse) error {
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

func (c *shardSearchCollector) ResetShard(shardID qviews.ShardID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.results, shardID.String())
}

type shardQueryCollector struct {
	mu      sync.Mutex
	results map[string][]*internalpb.RetrieveResults
}

func newShardQueryCollector() *shardQueryCollector {
	return &shardQueryCollector{
		results: make(map[string][]*internalpb.RetrieveResults),
	}
}

func (c *shardQueryCollector) Add(shardID qviews.ShardID, resp *viewpb.QueryOnViewResponse) error {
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

func (c *shardQueryCollector) ResetShard(shardID qviews.ShardID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.results, shardID.String())
}

// Requery failure aborts the whole parent operation. Retrying Phase 1 here would
// mix its old reduced search results with a new schema or data snapshot.
func (c *shardScanner) queryRetainedPlans(ctx context.Context, req *queryScanRequest) (*queryScanResult, error) {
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
	collector := newShardQueryCollector()
	group, groupCtx := errgroup.WithContext(ctx)
	for i, plan := range req.Plans {
		base := bases[i]
		executionCtx := contextutil.WithQueryWALReplica(groupCtx, plan.WALReplica)
		for _, node := range plan.WorkNodes {
			group.Go(func() error {
				request := proto.Clone(base).(*internalpb.RetrieveRequest)
				request.MvccTimestamp = legacyMVCCForNode(plan.Mvcc, node)
				response, err := c.shardClient.queryServiceClient.QueryOnView(executionCtx, node, &viewpb.QueryOnViewRequest{
					SegmentSelection: qviews.WorkNodeSelection(&viewpb.QueryPlan{WorkNodes: plan.Selections}, node).GetSegmentSelection(),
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
		}
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	results, err := collector.Reduce(ctx, req, req.Plans)
	if err != nil {
		return nil, err
	}
	return &queryScanResult{Results: results, Plans: req.Plans}, nil
}

// Prepare the worker payload before dispatch so a failed decode cannot leave
// workers from another shard running. Search refills already contain a PK plan.
func (req *queryScanRequest) retainedRequest(plan frame.ShardPlan) (*internalpb.RetrieveRequest, error) {
	if !req.PercentileCandidates {
		return req.Req, nil
	}
	if plan.PlannedRetrieve == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing planned percentile request")
	}
	base := proto.Clone(plan.PlannedRetrieve).(*internalpb.RetrieveRequest)
	expr := &planpb.PlanNode{}
	if err := proto.Unmarshal(base.SerializedExprPlan, expr); err != nil {
		return nil, merr.Wrap(err, "decode retained percentile plan")
	}
	query := expr.GetQuery()
	if query == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing query in retained percentile plan")
	}
	query.Aggregates = req.Req.Aggregates
	query.OrderByFields = nil
	query.Limit = -1
	payload, err := proto.Marshal(expr)
	if err != nil {
		return nil, err
	}
	base.SerializedExprPlan = payload
	base.CollectQueryReadUsage = req.Req.GetCollectQueryReadUsage()
	base.Aggregates = query.Aggregates
	base.OrderByFields = nil
	base.Limit = -1
	return base, nil
}
