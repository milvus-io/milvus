package queryclient

import (
	"context"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frontend"
	"github.com/milvus-io/milvus/internal/views/queryclient/operators"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type searchSnapshot struct {
	plans              []ShardPlan
	topkReduce, recall bool
	features           uint64
}

type searchAttempt struct {
	response                         *SearchResponse
	insufficient, topkReduce, recall bool
}

func (c *viewQueryClientImpl) Search(ctx context.Context, req *SearchRequest) (*SearchResponse, error) {
	if req == nil || req.Req == nil {
		return nil, merr.WrapErrParameterMissingMsg("search request")
	}
	return c.executeSearch(ctx, req.Req, nil, req.Options)
}

func (c *viewQueryClientImpl) HybridSearch(ctx context.Context, req *HybridSearchRequest) (*SearchResponse, error) {
	if req == nil || req.Req == nil {
		return nil, merr.WrapErrParameterMissingMsg("hybrid search request")
	}
	if len(req.Req.GetRequests()) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("hybrid search requires sub-search requests")
	}
	for i, sub := range req.Req.GetRequests() {
		if sub == nil {
			return nil, merr.WrapErrParameterInvalidMsg("hybrid search requests[%d] is nil", i)
		}
	}
	return c.executeSearch(ctx, frontend.ConvertHybridSearchToSearch(req.Req), req.Req, req.Options)
}

func (c *viewQueryClientImpl) ExplainSearch(ctx context.Context, req *milvuspb.SearchRequest) (*planparserv2.PlanExplanation, error) {
	if req == nil {
		return nil, merr.WrapErrParameterMissingMsg("search request")
	}
	if err := frontend.ValidateExplain(req); err != nil {
		return nil, err
	}
	m, err := c.deps.Metadata.GetCollectionMeta(ctx, req.GetDbName(), req.GetCollectionName(), 0)
	if err != nil {
		return nil, ToMilvusError(err)
	}
	cfg := c.cfg.RuntimeConfig()
	opts := RequestOptions{SkipFeatureCount: true, MustUsePartitionKey: cfg.MustUsePartitionKey}
	p, err := frontend.CompileSearch(ctx, req, nil, frontend.SearchConfig{Meta: m, Metadata: c.deps.Metadata, Runtime: cfg, Options: opts, NodeID: c.cfg.NodeID, Timestamp: tsoutil.ComposeTSByTime(time.Now()), ClusterID: c.cfg.ClusterID})
	if err != nil {
		return nil, ToMilvusError(err)
	}
	return p.Explain()
}

func (c *viewQueryClientImpl) executeSearch(ctx context.Context, req *milvuspb.SearchRequest, hybrid *milvuspb.HybridSearchRequest, opts RequestOptions) (*SearchResponse, error) {
	cfg := c.cfg.RuntimeConfig()
	opts.MustUsePartitionKey = opts.MustUsePartitionKey || cfg.MustUsePartitionKey
	var mask []bool
	var pkUsage *internalpb.QueryReadUsage
	var pkCold bool
	// Physical reads completed before a later operator retries are still billable.
	// Keep these separate from the diagnostics of the winning attempt.
	billable := &internalpb.QueryReadUsage{}
	if ids := req.GetIds(); ids != nil && typeutil.GetSizeOfIDs(ids) > 0 {
		if !opts.SkipFeatureCount {
			featureusage.Hit(featureusage.FeatureSearchByPrimaryKeys)
		}
		input, cold, err := c.readSearchInput(ctx, req, opts, cfg)
		if err != nil {
			return nil, ToMilvusError(err)
		}
		req, mask, pkUsage, pkCold = input.packed.Request, input.packed.ValidData, input.usage, cold
		if pkUsage != nil {
			if err := querymeter.AddReadUsage(billable, pkUsage); err != nil {
				return nil, err
			}
		}
		if len(mask) > 0 && req.Nq == 0 {
			r := &SearchResponse{Results: &milvuspb.SearchResults{Status: merr.Success(), Results: &schemapb.SearchResultData{NumQueries: int64(len(mask)), Ids: &schemapb.IDs{}, Topks: make([]int64, len(mask))}}, Meta: ExecutionMeta{CollectionID: input.meta.CollectionID, DBName: input.meta.DBName, ReadSchema: input.meta.Schema.CollectionSchema, ColdSearch: cold, NumQueries: int64(len(mask)), ReadUsage: pkUsage}}
			if err := applySearchUsage(r, opts, billable); err != nil {
				return nil, err
			}
			return r, nil
		}
	}
	var frozenTS uint64
	cold := pkCold
	run := func(ctx context.Context, optimized, count bool, groundTruthFor int64) (*searchAttempt, error) {
		attempt, loaded, err := readScope(ctx, c, req.GetDbName(), req.GetCollectionName(), groundTruthFor, req.SearchParams, opts, true, func(ctx context.Context, m *CollectionMeta, first bool) (*searchAttempt, error) {
			ts := frozenTS
			if ts == 0 {
				var e error
				ts, e = frontend.ReadTimestamp(ctx, req, m, c.deps.TimestampAllocator)
				if e != nil {
					return nil, e
				}
			}
			params := opts
			params.SkipFeatureCount = opts.SkipFeatureCount || !count || !first
			plan, e := frontend.CompileSearch(ctx, req, hybrid, frontend.SearchConfig{Meta: m, Metadata: c.deps.Metadata, Analyzer: c.deps.AnalyzerClient, Runtime: cfg, Options: params, Timestamp: ts, NodeID: c.cfg.NodeID, ClusterID: c.cfg.ClusterID, Optimized: optimized, GroundTruth: groundTruthFor != 0})
			if e != nil {
				return nil, e
			}
			if plan.GetIsIterator() {
				frozenTS = ts
			}
			if obs := c.observer(opts); obs != nil {
				obs.OnConsistencyResolved(ctx, plan.ConsistencyLevel)
			}
			return c.runSearch(ctx, req, plan, m, opts, billable)
		})
		cold = cold || loaded
		if err != nil {
			return nil, err
		}
		r := attempt.response
		if opts.OnSearchPass != nil {
			opts.OnSearchPass(r.Results, r.Meta.RelatedDataSize, r.Meta.StorageCost, groundTruthFor != 0)
		}
		if len(mask) > 0 {
			frontend.RestoreNullVectors(r.Results, mask)
			r.Meta.NumQueries = int64(len(mask))
		}
		return attempt, nil
	}
	approx := dag.Port[*searchAttempt]("ApproximateSearch")
	fallback := dag.Port[*searchAttempt]("ResultLimitCheck")
	final := dag.Port[*SearchResponse]("RecallEvaluation")
	graph, e := dag.Compile([]dag.Node{
		dag.Source(approx, func(ctx context.Context) (dag.Artifact[*searchAttempt], error) {
			a, e := run(ctx, true, true, 0)
			return dag.Artifact[*searchAttempt]{Value: a}, e
		}),
		dag.Map(fallback, approx, func(ctx context.Context, a *searchAttempt) (dag.Artifact[*searchAttempt], error) {
			if cfg.EnableResultLimitCheck && a.insufficient && a.topkReduce {
				b, e := run(ctx, false, false, 0)
				if e != nil {
					return dag.Artifact[*searchAttempt]{}, e
				}
				if e = addSearchRead(b.response, a.response.Meta.ReadUsage); e != nil {
					return dag.Artifact[*searchAttempt]{}, e
				}
				b.response.Meta.FallbackSearchCount = 1
				b.response.Meta.FallbackStillInsufficient = b.insufficient
				a = b
			}
			return dag.Artifact[*searchAttempt]{Value: a}, nil
		}),
		dag.Map(final, fallback, func(ctx context.Context, a *searchAttempt) (dag.Artifact[*SearchResponse], error) {
			r := a.response
			if a.recall && hybrid == nil {
				gt, e := run(ctx, false, false, r.Meta.CollectionID)
				if e != nil {
					return dag.Artifact[*SearchResponse]{}, e
				}
				scores, e := operators.Recall(r.Results.GetResults(), gt.response.Results.GetResults())
				if e != nil {
					return dag.Artifact[*SearchResponse]{}, e
				}
				copyOfMeta := r.Meta
				r = &SearchResponse{Results: proto.CloneOf(r.Results), Meta: copyOfMeta}
				r.Results.Results.Recalls = scores
				r.Meta.RecallSearchCount = 1
				if e = addSearchRead(r, gt.response.Meta.ReadUsage); e != nil {
					return dag.Artifact[*SearchResponse]{}, e
				}
			}
			return dag.Artifact[*SearchResponse]{Value: r}, nil
		}),
	}, final)
	if e != nil {
		return nil, e
	}
	out, e := graph.Run(ctx)
	if e != nil {
		return nil, ToMilvusError(e)
	}
	resp, err := dag.Get(out, final)
	if err != nil {
		return nil, err
	}
	resp.Meta.ColdSearch = cold
	if err := addSearchRead(resp, pkUsage); err != nil {
		return nil, err
	}
	if err := applySearchUsage(resp, opts, billable); err != nil {
		return nil, err
	}
	return resp, nil
}

// pkInput belongs to the successful PK lookup and remains stable across ANN retries.
type pkInput struct {
	packed *frontend.PackedSearch
	usage  *internalpb.QueryReadUsage
	meta   *CollectionMeta
}

func (c *viewQueryClientImpl) readSearchInput(ctx context.Context, req *milvuspb.SearchRequest, opts RequestOptions, cfg RuntimeConfig) (pkInput, bool, error) {
	return readScope(ctx, c, req.GetDbName(), req.GetCollectionName(), 0, req.SearchParams, opts, false, func(ctx context.Context, m *CollectionMeta, _ bool) (pkInput, error) {
		input, err := frontend.PlanSearchByPK(req, m)
		if err != nil {
			return pkInput{}, err
		}
		inner := opts
		inner.QueryLabel = metrics.QueryLabel
		inner.SkipFeatureCount = true
		q := &QueryRequest{Req: input.Query, IDs: req.GetIds(), Options: inner}
		ts, err := frontend.ReadTimestamp(ctx, input.Query, m, c.deps.TimestampAllocator)
		if err != nil {
			return pkInput{}, err
		}
		plan, err := frontend.BindQuery(ctx, q, m, c.deps.Metadata, cfg, c.cfg.NodeID, ts, c.observer(opts), false, nil, nil)
		if err != nil {
			return pkInput{}, err
		}
		rows := dag.Port[*QueryResponse]("ReadSearchInputs")
		packed := dag.Port[pkInput]("PackPlaceholder")
		graph, err := dag.Compile([]dag.Node{
			dag.Source(rows, func(ctx context.Context) (dag.Artifact[*QueryResponse], error) {
				r, err := c.runQuery(ctx, q, m, plan, nil, cfg)
				return dag.Artifact[*QueryResponse]{Value: r}, err
			}),
			dag.Map(packed, rows, func(_ context.Context, r *QueryResponse) (dag.Artifact[pkInput], error) {
				ph, err := input.Pack(r.Results)
				return dag.Artifact[pkInput]{Value: pkInput{packed: ph, usage: r.Meta.ReadUsage, meta: m}}, err
			}),
		}, packed)
		if err != nil {
			return pkInput{}, err
		}
		result, err := graph.Run(ctx)
		if err != nil {
			return pkInput{}, err
		}
		return dag.Get(result, packed)
	})
}

func addSearchRead(r *SearchResponse, usage *internalpb.QueryReadUsage) error {
	if usage == nil {
		return nil
	}
	total := proto.CloneOf(r.Meta.ReadUsage)
	if total == nil {
		total = &internalpb.QueryReadUsage{}
	}
	if err := querymeter.AddReadUsage(total, usage); err != nil {
		return err
	}
	r.Meta.ReadUsage = total
	return nil
}

func applySearchUsage(r *SearchResponse, opts RequestOptions, billable *internalpb.QueryReadUsage) error {
	if !opts.CollectReadUsage {
		return nil
	}
	returned, err := storage.LogicalSearchResultBytes(r.Results.GetResults(), r.Meta.ReadSchema)
	if err != nil {
		return err
	}
	r.Meta.Usage, err = querymeter.SplitReadBytes(billable, returned)
	r.Meta.UsageBytes = r.Meta.Usage.Total()
	return err
}

func (c *viewQueryClientImpl) runSearch(ctx context.Context, req *milvuspb.SearchRequest, p *frontend.SearchPlan, m *CollectionMeta, opts RequestOptions, billable *internalpb.QueryReadUsage) (*searchAttempt, error) {
	var reduceStart time.Time
	out, err := frontend.RunSearch(ctx, p, func(ctx context.Context, request *internalpb.SearchRequest) (dag.Artifact[*frontend.SearchScan[searchSnapshot]], error) {
		scan, err := c.scanSearch(ctx, p, request)
		if err == nil && scan.Delta.ReadUsage != nil {
			err = querymeter.AddReadUsage(billable, scan.Delta.ReadUsage)
		}
		// Streaming pre-reduction is part of the scan, before result processing.
		reduceStart = time.Now()
		return scan, err
	}, func(ctx context.Context, s searchSnapshot, ids *schemapb.IDs, fields []string) (dag.Artifact[[]*schemapb.FieldData], error) {
		var empty dag.Artifact[[]*schemapb.FieldData]
		pk, err := m.Schema.GetPkField()
		if err != nil {
			return empty, err
		}
		queryOpts := opts
		queryOpts.QueryLabel = metrics.ReQueryLabel
		queryOpts.SkipFeatureCount = true
		q := &QueryRequest{Req: &milvuspb.QueryRequest{DbName: m.DBName, CollectionName: m.Schema.GetName(), QueryParams: []*commonpb.KeyValuePair{{Key: frontend.CollectionID, Value: strconv.FormatInt(m.CollectionID, 10)}}, PartitionNames: req.GetPartitionNames(), NotReturnAllMeta: req.GetNotReturnAllMeta(), ConsistencyLevel: p.ConsistencyLevel, GuaranteeTimestamp: p.GuaranteeTimestamp, OutputFields: fields}, IDs: ids, Options: queryOpts}
		res, err := c.queryRetained(ctx, q, m, s.plans, planparserv2.CreateRequeryPlan(pk, ids), p.Base.Timestamp, p.PartitionIDs)
		if err != nil {
			return empty, err
		}
		if res.Meta.ReadUsage != nil {
			if err := querymeter.AddReadUsage(billable, res.Meta.ReadUsage); err != nil {
				return empty, err
			}
		}
		return dag.Artifact[[]*schemapb.FieldData]{Value: res.Results.GetFieldsData(), Delta: dag.Delta{ScannedRemoteBytes: res.Meta.StorageCost.ScannedRemoteBytes, ScannedTotalBytes: res.Meta.StorageCost.ScannedTotalBytes, ReadUsage: res.Meta.ReadUsage}}, nil
	})
	if err != nil {
		return nil, err
	}
	c.observeReduceLatency(metrics.SearchLabel, reduceStart)
	delta := out.Delta
	p.RecordExecution(out.Snapshot.features, delta.ScannedRemoteBytes)
	r := &SearchResponse{Results: out.Result, Meta: ExecutionMeta{CollectionID: m.CollectionID, DBName: m.DBName, ReadSchema: m.Schema.CollectionSchema, BarrierMVCC: p.GetMvccTimestamp(), PartitionIDs: p.GetPartitionIDs(), VChannels: m.VChannels, ActualConsistencyLevel: p.ConsistencyLevel, GuaranteeTimestamp: p.GuaranteeTimestamp, SessionTs: out.Result.GetSessionTs(), Plans: out.Snapshot.plans, ChannelSnapshots: delta.ChannelSnapshots, NumQueries: p.Nq, ReadUsage: delta.ReadUsage, RelatedDataSize: delta.RelatedDataSize, AllCount: out.Result.GetResults().GetAllSearchCount(), StorageCost: segcore.StorageCost{ScannedRemoteBytes: delta.ScannedRemoteBytes, ScannedTotalBytes: delta.ScannedTotalBytes}}}
	return &searchAttempt{response: r, insufficient: out.Insufficient, topkReduce: out.Snapshot.topkReduce, recall: out.Snapshot.recall}, nil
}

func (c *viewQueryClientImpl) scanSearch(ctx context.Context, p *frontend.SearchPlan, req *internalpb.SearchRequest) (dag.Artifact[*frontend.SearchScan[searchSnapshot]], error) {
	var empty dag.Artifact[*frontend.SearchScan[searchSnapshot]]
	streaming := p.Runtime.EnableReduceStream && !req.GetCollectSearchReadUsage()
	attempts := 1
	if streaming {
		attempts = c.cfg.MaxRetries
		req = p.ScanRequest(req)
	}
	var last error
	var retryErrors []error
	for range attempts {
		var streams []searchreducestream.ReduceStream
		var pending streamPlans
		var err error
		v := &frontend.SearchScan[searchSnapshot]{}
		if streaming {
			streams, pending, err = c.searchStream(ctx, req, p.Runtime.ReduceStreamChunkBytes, retryErrors)
		} else {
			v.Rows, v.Snapshot.plans, err = c.searchBatch(ctx, req)
		}
		if err != nil {
			if ctx.Err() != nil {
				return empty, context.Cause(ctx)
			}
			if streaming && viewerror.AsViewError(err).IsRetryable() {
				last = err
				continue
			}
			return empty, c.loadError(ctx, p.CollectionID, p.PartitionIDs, err)
		}
		delta := dag.Delta{ChannelSnapshots: map[string]uint64{}}
		collect := func(chunk *internalpb.SearchResults) {
			ss := &v.Snapshot
			ss.features |= chunk.GetFeatureBits()
			ss.topkReduce = ss.topkReduce || chunk.GetIsTopkReduce()
			ss.recall = ss.recall || chunk.GetIsRecallEvaluation()
			delta.ScannedRemoteBytes += chunk.GetScannedRemoteBytes()
			delta.ScannedTotalBytes += chunk.GetScannedTotalBytes()
			delta.RelatedDataSize += chunk.GetCostAggregation().GetTotalRelatedDataSize()
			for channel, ts := range chunk.GetChannelsMvcc() {
				delta.ChannelSnapshots[channel] = max(delta.ChannelSnapshots[channel], ts)
			}
		}
		if streaming {
			var closeErr error
			if req.GetIsAdvanced() {
				v.Candidates, err, closeErr = p.ConsumeSearchStreams(req, nil, streams, collect)
			} else {
				v.Candidates, err, closeErr = p.ConsumeSearchStreams(req, streams[0], nil, collect)
			}
			if err != nil {
				if closeErr != nil {
					mlog.Warn(ctx, "failed to close search stream", mlog.Err(closeErr))
				}
				if ctx.Err() != nil {
					return empty, context.Cause(ctx)
				}
				if viewerror.AsViewError(err).IsRetryable() || status.Code(err) == codes.Unavailable {
					last = err
					retryErrors = append(retryErrors, err)
					continue
				}
				return empty, c.loadError(ctx, p.CollectionID, p.PartitionIDs, err)
			}
			if closeErr != nil {
				return empty, closeErr
			}
			v.Snapshot.plans = pending.snapshots()
		} else {
			for _, row := range v.Rows {
				collect(row)
			}
		}
		if req.GetCollectSearchReadUsage() {
			delta.ReadUsage, err = querymeter.CollectSearchUsage(v.Rows)
			if err != nil {
				return empty, err
			}
		}
		for _, plan := range v.Snapshot.plans {
			v.Snapshot.features |= executionSummaryFeatureBits(plan.ExecutionSummary)
			ch := plan.ShardID.VChannel
			if _, ok := delta.ChannelSnapshots[ch]; !ok {
				delta.ChannelSnapshots[ch] = max(plan.Mvcc.GetGrowingTimetick(), plan.Mvcc.GetTransformingTimetick())
			}
		}
		return dag.Artifact[*frontend.SearchScan[searchSnapshot]]{Value: v, Delta: delta}, nil
	}
	return empty, c.loadError(ctx, p.CollectionID, p.PartitionIDs, last)
}
