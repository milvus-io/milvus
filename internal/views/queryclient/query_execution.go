package queryclient

import (
	"context"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frontend"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type queryScan struct {
	rows  []*internalpb.RetrieveResults
	plans []ShardPlan
	count int64
	flags uint64
}

func (c *viewQueryClientImpl) Query(ctx context.Context, req *QueryRequest) (*QueryResponse, error) {
	if req == nil || req.Req == nil {
		return nil, merr.WrapErrParameterMissingMsg("query request")
	}
	cfg := c.cfg.RuntimeConfig()
	var iteratorTimestamp uint64
	label := req.Options.QueryLabel
	topLevel := label != metrics.DeleteQueryLabel && label != metrics.UpsertQueryLabel && label != metrics.ReQueryLabel
	resp, cold, err := readScope(ctx, c, req.Req.GetDbName(), req.Req.GetCollectionName(), 0, req.Req.GetQueryParams(), req.Options, topLevel, func(ctx context.Context, m *CollectionMeta, first bool) (*QueryResponse, error) {
		attempt := *req
		if !first && attempt.BarrierMVCCOnRetry != nil {
			var err error
			attempt.BarrierMVCC, err = attempt.BarrierMVCCOnRetry(ctx)
			if err != nil {
				return nil, err
			}
		}
		ts := attempt.BarrierMVCC
		if ts == 0 {
			ts = iteratorTimestamp
		}
		if ts == 0 {
			var err error
			ts, err = frontend.ReadTimestamp(ctx, req.Req, m, c.deps.TimestampAllocator)
			if err != nil {
				return nil, err
			}
		}
		plan, err := frontend.BindQuery(ctx, &attempt, m, c.deps.Metadata, cfg, c.cfg.NodeID, ts, c.observer(req.Options), first, nil, nil)
		if err != nil {
			return nil, err
		}
		if plan.GetIsIterator() {
			iteratorTimestamp = ts
		}
		return c.runQuery(ctx, &attempt, m, plan, nil, cfg)
	})
	if err != nil {
		return nil, ToMilvusError(err)
	}
	resp.Meta.ColdSearch = cold
	return resp, nil
}

// queryRetained binds the fields to fetch to the successful search's exact schema,
// partition scope, timestamp, WAL owner and worker selections.
func (c *viewQueryClientImpl) queryRetained(ctx context.Context, req *QueryRequest, m *CollectionMeta, plans []ShardPlan, predicate *planpb.PlanNode, ts uint64, partitions []int64) (*QueryResponse, error) {
	if plans == nil {
		return nil, merr.WrapErrServiceInternalMsg("retained query requires the search shard plans")
	}
	cfg := c.cfg.RuntimeConfig()
	plan, err := frontend.BindQuery(ctx, req, m, c.deps.Metadata, cfg, c.cfg.NodeID, ts, c.observer(req.Options), false, predicate, partitions)
	if err != nil {
		return nil, err
	}
	return c.runQuery(ctx, req, m, plan, plans, cfg)
}

func (c *viewQueryClientImpl) observeReduceLatency(label string, started time.Time) {
	metrics.ProxyReduceResultLatency.WithLabelValues(strconv.FormatInt(c.cfg.NodeID, 10), label).Observe(float64(time.Since(started).Microseconds()) / 1000.0)
}

func (c *viewQueryClientImpl) runQuery(ctx context.Context, req *QueryRequest, m *CollectionMeta, plan *frontend.QueryPlan, retained []ShardPlan, cfg RuntimeConfig) (*QueryResponse, error) {
	var executeStart, reduceStart time.Time
	scan := dag.Port[queryScan]("QueryScan")
	reduced := dag.Port[*milvuspb.QueryResults]("QueryReduce")
	final := dag.Port[*milvuspb.QueryResults]("Finalize")
	graph, err := dag.Compile([]dag.Node{
		dag.Source(scan, func(ctx context.Context) (dag.Artifact[queryScan], error) {
			executeStart = time.Now()
			return c.scanQuery(ctx, plan, m.Schema.CollectionSchema, retained, cfg, req.RequireComplete)
		}),
		dag.Map(reduced, scan, func(ctx context.Context, s queryScan) (dag.Artifact[*milvuspb.QueryResults], error) {
			reduceStart = time.Now()
			var output dag.Artifact[*milvuspb.QueryResults]
			var err error
			if req.RequireComplete {
				output.Value, err = deleteResult(m, s.rows)
			} else {
				output.Value, err = plan.Reduce(ctx, s.rows, func(ctx context.Context, scans []*planpb.Aggregate) (*agg.FinalAggregationResult, error) {
					return c.readPercentileCandidates(ctx, plan, m.Schema.CollectionSchema, s.plans, scans, &output.Delta)
				})
			}
			return output, err
		}),
		dag.Map(final, reduced, func(ctx context.Context, r *milvuspb.QueryResults) (dag.Artifact[*milvuspb.QueryResults], error) {
			out, err := plan.Finalize(ctx, r)
			return dag.Artifact[*milvuspb.QueryResults]{Value: out}, err
		}),
	}, final, scan)
	if err != nil {
		return nil, err
	}
	outcome, err := graph.Run(ctx)
	if err != nil {
		return nil, err
	}
	result, err := dag.Get(outcome, final)
	if err != nil {
		return nil, err
	}
	s, err := dag.Get(outcome, scan)
	if err != nil {
		return nil, err
	}
	c.observeReduceLatency(plan.GetQueryLabel(), reduceStart)
	delta := outcome.Delta
	meta := ExecutionMeta{
		BarrierMVCC:            plan.GetMvccTimestamp(),
		PartitionIDs:           plan.GetPartitionIDs(),
		VChannels:              m.VChannels,
		DBName:                 m.DBName,
		CollectionID:           m.CollectionID,
		ReadSchema:             m.Schema.CollectionSchema,
		ActualConsistencyLevel: plan.GetConsistencyLevel(),
		GuaranteeTimestamp:     plan.GetGuaranteeTimestamp(),
		SessionTs:              result.GetSessionTs(),
		Plans:                  s.plans,
		ChannelSnapshots:       delta.ChannelSnapshots,
		AllCount:               s.count,
		ReadUsage:              delta.ReadUsage,
		RelatedDataSize:        delta.RelatedDataSize,
		StorageCost: segcore.StorageCost{
			ScannedRemoteBytes: delta.ScannedRemoteBytes,
			ScannedTotalBytes:  delta.ScannedTotalBytes,
		},
	}
	if delta.ReadUsage != nil && (req.Options.QueryLabel == "" || req.Options.QueryLabel == metrics.QueryLabel) {
		bytes, err := storage.LogicalQueryResultBytes(result, m.Schema.CollectionSchema)
		if err != nil {
			return nil, err
		}
		meta.Usage, err = querymeter.SplitReadBytes(delta.ReadUsage, bytes)
		if err != nil {
			return nil, err
		}
		meta.UsageBytes = meta.Usage.Total()
	}
	metrics.ProxyQueryExecuteLatency.WithLabelValues(strconv.FormatInt(c.cfg.NodeID, 10), plan.GetQueryLabel(), "query").
		Observe(float64(time.Since(executeStart).Microseconds()) / 1000.0)
	plan.RecordExecution(s.flags, delta.ScannedRemoteBytes)
	return &QueryResponse{Results: result, Meta: meta}, nil
}

func (c *viewQueryClientImpl) scanQuery(ctx context.Context, p *frontend.QueryPlan, schema *schemapb.CollectionSchema, plans []ShardPlan, cfg RuntimeConfig, complete bool) (dag.Artifact[queryScan], error) {
	var empty dag.Artifact[queryScan]
	// Non-nil plans (including an empty slice) pin a retained read. Percentiles
	// need per-shard summaries and the winning plans for a possible rescan.
	if plans != nil || !cfg.EnableReduceStream || p.GetCollectQueryReadUsage() || complete || agg.HasPercentile(p.Aggregates) {
		var rows []*internalpb.RetrieveResults
		var err error
		if plans != nil {
			rows, err = c.queryRetainedPlans(ctx, p.RetrieveRequest, schema, plans, false)
		} else {
			rows, plans, err = c.queryBatch(ctx, p.RetrieveRequest, schema, complete)
		}
		if err != nil {
			if ctx.Err() != nil {
				return empty, context.Cause(ctx)
			}
			return empty, c.loadError(ctx, p.CollectionID, p.PartitionIDs, err)
		}
		return queryScanResult(rows, plans, p.GetCollectQueryReadUsage())
	}
	var last error
	var retryErrors []error
	for range c.cfg.MaxRetries {
		stream, pending, err := c.queryStream(ctx, p.RetrieveRequest, schema, cfg.ReduceStreamChunkBytes, retryErrors)
		if err != nil {
			if ctx.Err() != nil {
				return empty, context.Cause(ctx)
			}
			if viewerror.AsViewError(err).IsRetryable() {
				last = err
				continue
			}
			return empty, c.loadError(ctx, p.CollectionID, p.PartitionIDs, err)
		}
		chunk, err := p.ConsumeStream(stream, p.MaxOutputSize())
		closeErr := stream.Close()
		if err != nil {
			if closeErr != nil {
				mlog.Warn(ctx, "failed to close Query result stream", mlog.Err(closeErr))
			}
			if ctx.Err() != nil {
				return empty, context.Cause(ctx)
			}
			if viewerror.AsViewError(err).IsRetryable() || status.Code(err) == codes.Unavailable {
				retryErrors = append(retryErrors, err)
				last = err
				continue
			}
			return empty, c.loadError(ctx, p.CollectionID, p.PartitionIDs, err)
		}
		if closeErr != nil {
			return empty, ToMilvusError(closeErr)
		}
		return queryScanResult([]*internalpb.RetrieveResults{chunk}, pending.snapshots(), false)
	}
	return empty, c.loadError(ctx, p.CollectionID, p.PartitionIDs, last)
}

// The candidate pass uses the original view and TTL cutoffs. A failed rescan
// returns to the enclosing query attempt so its bounds cannot survive a replan.
func (c *viewQueryClientImpl) readPercentileCandidates(ctx context.Context, plan *frontend.QueryPlan, schema *schemapb.CollectionSchema, plans []ShardPlan, scans []*planpb.Aggregate, delta *dag.Delta) (*agg.FinalAggregationResult, error) {
	req := &internalpb.RetrieveRequest{
		GroupByFieldIds:       plan.GroupByFieldIds,
		Aggregates:            scans,
		CollectQueryReadUsage: plan.GetCollectQueryReadUsage(),
	}
	rows, err := c.queryRetainedPlans(ctx, req, schema, plans, true)
	if err != nil {
		return nil, err
	}
	// Charge the extra scan once. The first scan owns snapshots and row counts.
	scan, err := queryScanResult(rows, nil, req.CollectQueryReadUsage)
	if err != nil {
		return nil, err
	}
	*delta = scan.Delta
	reducer := agg.NewGroupAggReducer(req.GroupByFieldIds, scans, -1, schema)
	parts, err := reducer.DecodeInternalResults(rows)
	if err != nil {
		return nil, err
	}
	return reducer.ReduceForFinal(ctx, parts)
}

func queryScanResult(rows []*internalpb.RetrieveResults, plans []ShardPlan, meter bool) (dag.Artifact[queryScan], error) {
	scan := queryScan{rows: rows, plans: plans}
	delta := dag.Delta{ChannelSnapshots: make(map[string]uint64, len(plans))}
	if meter {
		delta.ReadUsage = &internalpb.QueryReadUsage{}
	}
	for _, p := range plans {
		delta.ChannelSnapshots[p.ShardID.VChannel] = max(p.Mvcc.GetGrowingTimetick(), p.Mvcc.GetTransformingTimetick())
		scan.flags |= executionSummaryFeatureBits(p.ExecutionSummary)
	}
	for _, r := range rows {
		scan.count += r.GetAllRetrieveCount()
		scan.flags |= r.GetFeatureBits()
		delta.RelatedDataSize += r.GetCostAggregation().GetTotalRelatedDataSize()
		delta.ScannedRemoteBytes += r.GetScannedRemoteBytes()
		delta.ScannedTotalBytes += r.GetScannedTotalBytes()
		if meter {
			if err := querymeter.AddReadUsage(delta.ReadUsage, r.GetCostAggregation().GetQueryReadUsage()); err != nil {
				return dag.Artifact[queryScan]{}, err
			}
		}
	}
	return dag.Artifact[queryScan]{Value: scan, Delta: delta}, nil
}

// deleteResult materializes every matching PK before the caller starts producing deletes.
func deleteResult(m *CollectionMeta, rows []*internalpb.RetrieveResults) (*milvuspb.QueryResults, error) {
	pk, err := m.Schema.GetPkField()
	if err != nil {
		return nil, err
	}
	seen := typeutil.NewSet[any]()
	ids := &schemapb.IDs{}
	for _, r := range rows {
		if r.GetHasMoreResult() {
			return nil, merr.WrapErrServiceInternalMsg("incomplete QueryView batch for complex delete")
		}
		for i := 0; i < typeutil.GetSizeOfIDs(r.GetIds()); i++ {
			id := typeutil.GetPK(r.GetIds(), int64(i))
			if !seen.Contain(id) {
				seen.Insert(id)
				typeutil.AppendID(ids, id)
			}
		}
	}
	values := &schemapb.ScalarField{}
	if pk.GetDataType() == schemapb.DataType_Int64 {
		values.Data = &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids.GetIntId().GetData()}}
	} else {
		values.Data = &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: ids.GetStrId().GetData()}}
	}
	field := &schemapb.FieldData{FieldName: pk.GetName(), FieldId: pk.GetFieldID(), Type: pk.GetDataType(), Field: &schemapb.FieldData_Scalars{Scalars: values}}
	return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{field}}, nil
}
