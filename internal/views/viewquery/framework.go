package viewquery

import (
	"bytes"
	"context"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/clusterquery"
	"github.com/milvus-io/milvus/internal/util/shallowcopy"
	"github.com/milvus-io/milvus/internal/views/execution"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	sq "github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type coordinator struct {
	provider  SegmentHandleProvider
	optimizer optimizer.LocalOptimizer
	scheduler *sq.SQScheduler
}

func NewFramework(provider SegmentHandleProvider, optimizer optimizer.LocalOptimizer, scheduler *sq.SQScheduler) *Framework {
	f := &Framework{provider: provider, execution: &coordinator{provider, optimizer, scheduler}}
	if scheduler != nil {
		f.onFull = scheduler.CleanupQueued
	}
	return f
}

func (f *coordinator) statistics(ctx context.Context, req *viewpb.StatisticsOnViewRequest) (int64, error) {
	return CountRows(ctx, f.provider, req)
}

// CountRows serves both the Phase 2 RPC and the growing contribution in GetQueryPlan.
func CountRows(ctx context.Context, provider SegmentHandleProvider, req *viewpb.StatisticsOnViewRequest) (int64, error) {
	scope := readScope(req.ShardId, req.Version, req.Mvcc, req.PartitionIds)
	opened, err := provider.OpenScope(ctx, scope)
	if err != nil {
		return 0, err
	}
	defer opened.Release()
	reads, err := opened.Pin(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer reads.Release()
	var rows int64
	for _, seg := range reads.Segments {
		if err := context.Cause(ctx); err != nil {
			return 0, err
		}
		rows += seg.Segment.RowNum()
	}
	return rows, nil
}

// optimizeAndPin runs in the RPC goroutine while the selected View is leased.
func optimizeAndPin[T any](ctx context.Context, provider SegmentHandleProvider, scope ReadScope, req T, optimize func(context.Context, T, optimizer.LocalSegmentScope) (optimizer.LocalOptimization, error), reportPruned bool) (*sq.PinnedSegments, []int64, error) {
	opened, err := provider.OpenScope(ctx, scope)
	if err != nil {
		return nil, nil, err
	}
	defer opened.Release()
	timer := workerQueryOptimize.Begin()
	plan, err := optimize(ctx, req, opened.Local)
	timer.End(err)
	if err != nil {
		return nil, nil, err
	}
	reads, err := opened.Pin(ctx, plan.SegmentSelection)
	if err != nil {
		return nil, nil, err
	}
	if reportPruned {
		return reads, opened.Local.PrunedSegmentIDs(plan.SegmentSelection), nil
	}
	return reads, nil, nil
}

func (f *coordinator) search(ctx context.Context, req *viewpb.SearchOnViewRequest) (_ *internalpb.SearchResults, err error) {
	timer := workerQueryTotal.Begin()
	defer timer.EndError(&err)
	input := req.LegacyReq
	requests := []*internalpb.SearchRequest{input}
	if input.IsAdvanced {
		if len(req.SubSelections) != 0 && len(req.SubSelections) != len(input.SubReqs) {
			return nil, merr.WrapErrServiceInternalMsg("hybrid segment selections do not match subrequests")
		}
		if len(req.SubExecutionOptions) != 0 && len(req.SubExecutionOptions) != len(input.SubReqs) {
			return nil, merr.WrapErrServiceInternalMsg("hybrid execution options do not match subrequests")
		}
		requests, err = BuildSubSearchRequests(input)
		if err != nil {
			return nil, err
		}
	} else {
		// The optimizer and pinned timestamp use private fields; vectors and plan bytes are read-only.
		requests[0] = shallowcopy.Message(input)
	}
	results := make([]*internalpb.SearchResults, len(requests))
	pruned := make([][]int64, len(requests))
	inputs := make([]sq.SearchSegmentsInput, 0, len(requests))
	indices := make([]int, 0, len(requests))
	begin, err := f.scheduler.BeginSQ(ctx, sq.SQInput[sq.SQMeta]{Payload: sq.SQMeta{Operation: "search", RequestID: input.ReqID, Username: input.Username}})
	if err != nil {
		return nil, err
	}
	h := begin.Payload
	defer closeHandle(h, &err)
	ctx = h.Context()
	defer func() {
		for _, in := range inputs {
			in.Prepared.Release()
			in.Reads.Release()
		}
	}()
	for i, search := range requests {
		if input.IsAdvanced && input.SubReqs[i].GetSkip() {
			results[i] = emptySearchResults(search)
			continue
		}
		scope := readScope(req.ShardId, req.Version, req.Mvcc, search.PartitionIDs)
		scope.SchemaVersion = &search.SchemaVersion
		scope.SkipGrowing = search.IgnoreGrowing
		scope.Selection = subSelection(req, i)
		options := req.ExecutionOptions
		if input.IsAdvanced && len(req.SubExecutionOptions) > 0 && req.SubExecutionOptions[i] != nil {
			options = req.SubExecutionOptions[i]
		}
		hasClusterHints := !input.GetIsAdvanced() &&
			!options.GetFilterOnly() &&
			len(req.GetVectorClusterHints()) > 0
		var (
			beforeShape   clusterquery.ProbeShape
			hadProbeShape bool
			beforePlan    []byte
			beforeFieldID int64
			beforeNq      int64
			beforeTopk    int64
			beforeMetric  string
			beforeIsIter  bool
			beforeIsAdv   bool
		)
		if hasClusterHints {
			beforeShape, hadProbeShape = clusterquery.RequestProbeShape(search)
			if hadProbeShape {
				beforePlan = slices.Clone(search.GetSerializedExprPlan())
				beforeFieldID = search.GetFieldId()
				beforeNq = search.GetNq()
				beforeTopk = search.GetTopk()
				beforeMetric = search.GetMetricType()
				beforeIsIter = search.GetIsIterator()
				beforeIsAdv = search.GetIsAdvanced()
			}
		}
		acquire := workerQueryAcquire.Begin()
		reads, excluded, err := optimizeAndPin(ctx, f.provider, scope, search, f.optimizer.OptimizeSearch, options.GetFilterOnly())
		pruned[i] = excluded
		acquire.End(err)
		if err != nil {
			return nil, err
		}
		if len(reads.Segments) == 0 {
			reads.Release()
			results[i] = emptySearchResults(search)
			continue
		}
		search.MvccTimestamp = reads.ReadTimestamp
		plan := &querypb.SearchRequest{Req: search, SegmentIDs: reads.IDs(), DmlChannels: []string{reads.VChannel}, Scope: reads.Scope, FilterOnly: options.GetFilterOnly(), EnableExprCache: options.GetEnableExprCache()}
		if hasClusterHints {
			probeShapeValid := false
			if hadProbeShape {
				unchanged := search.GetFieldId() == beforeFieldID &&
					search.GetNq() == beforeNq &&
					search.GetTopk() == beforeTopk &&
					search.GetMetricType() == beforeMetric &&
					search.GetIsIterator() == beforeIsIter &&
					search.GetIsAdvanced() == beforeIsAdv &&
					bytes.Equal(beforePlan, search.GetSerializedExprPlan())
				if unchanged {
					probeShapeValid = true
				} else if afterShape, ok := clusterquery.RequestProbeShape(search); ok && afterShape == beforeShape {
					probeShapeValid = true
				}
			}
			nq := search.GetNq()
			fieldID := search.GetFieldId()
			rawHints := req.GetVectorClusterHints()
			for _, pinned := range reads.Segments {
				seg := pinned.Segment
				if seg == nil {
					continue
				}
				h := rawHints[seg.ID()]
				if h == nil {
					continue
				}
				info := seg.LoadInfo()
				_, countOK := clusterquery.Count(h, nq)
				valid := probeShapeValid &&
					info != nil &&
					countOK &&
					info.GetClusterGroupId() > 0 &&
					h.GetClusterGroupId() == info.GetClusterGroupId() &&
					h.GetFieldId() == fieldID &&
					h.GetNumRows() == info.GetNumOfRows()
				if !valid {
					metrics.ClusterQueryHintSegmentsTotal.WithLabelValues("unconstrained_fallback").Inc()
					continue
				}
				if plan.VectorClusterHints == nil {
					plan.VectorClusterHints = make(map[int64]*clusteringpb.VectorSegmentSearchHints, len(reads.Segments))
				}
				plan.VectorClusterHints[seg.ID()] = h
				metrics.ClusterQueryHintSegmentsTotal.WithLabelValues(classifySegmentHintMode(h, nq)).Inc()
			}
		}
		var selected []segments.Segment
		if search.GetCollectSearchReadUsage() {
			selected = reads.Selected()
		}
		prepared, err := execution.PrepareViewSearch(ctx, reads.Collection, plan, selected, f.scheduler.NodeID())
		if err != nil {
			reads.Release()
			return nil, err
		}
		// A cache-only subquery override must preserve the proxy's request-wide opt-in.
		if (req.ExecutionOptions.GetReturnHitLocations() || options.GetReturnHitLocations()) && !options.GetFilterOnly() {
			prepared.CollectHitLocations()
		}
		inputs = append(inputs, sq.SearchSegmentsInput{Reads: reads, Plan: plan, Prepared: prepared})
		indices = append(indices, i)
	}
	var future *sq.Future[[]*internalpb.SearchResults]
	if len(inputs) > 0 {
		future, err = h.SubmitSearches(inputs, input.IsAdvanced)
		if err != nil {
			return nil, err
		}
		for _, in := range inputs {
			in.Reads.Release()
		}
		inputs = nil
	}
	execute := workerQueryExecute.Begin()
	defer execute.EndError(&err)
	if future != nil {
		completed, err := future.Await()
		if err != nil {
			return nil, err
		}
		for i, result := range completed.Payload {
			results[indices[i]] = result
		}
	}
	for i, ids := range pruned {
		if len(ids) > 0 {
			// Keep sibling results independent when scans share a merged result.
			result := results[i]
			result.SealedSegmentIDsSearched = slices.Concat(result.SealedSegmentIDsSearched, ids)
			result.FilterValidCounts = append(slices.Clip(result.FilterValidCounts), make([]int64, len(ids))...)
		}
	}
	if input.IsAdvanced {
		return finishAdvancedSearch(input, results)
	}
	return results[0], nil
}

func await[T any](f *sq.Future[T], err error) (out sq.SQOutput[T], _ error) {
	if err != nil {
		return out, err
	}
	return f.Await()
}

// Preserve the scheduler's first failure even when a provider returns ctx.Err().
func closeHandle(h *sq.SQHandle, err *error) {
	if *err != nil {
		*err = h.Fail(*err)
	}
	h.Close()
}

func (f *coordinator) query(ctx context.Context, req *viewpb.QueryOnViewRequest) (_ *internalpb.RetrieveResults, err error) {
	in := req.LegacyReq
	begin, err := f.scheduler.BeginSQ(ctx, sq.SQInput[sq.SQMeta]{Payload: sq.SQMeta{Operation: "query", RequestID: in.ReqID, Username: in.Username}})
	if err != nil {
		return nil, err
	}
	h := begin.Payload
	defer closeHandle(h, &err)
	ctx = h.Context()
	scope := readScope(req.ShardId, req.Version, req.Mvcc, in.PartitionIDs)
	scope.SchemaVersion = &in.SchemaVersion
	scope.SkipGrowing = in.IgnoreGrowing
	scope.Selection = req.SegmentSelection
	query := proto.CloneOf(in)
	reads, _, err := optimizeAndPin(ctx, f.provider, scope, query, f.optimizer.OptimizeRetrieve, false)
	if err != nil {
		return nil, err
	}
	defer reads.Release()
	if len(reads.Segments) == 0 {
		return emptyQueryResults(in), nil
	}
	query.MvccTimestamp = reads.ReadTimestamp
	plan := &querypb.QueryRequest{Req: query, SegmentIDs: reads.IDs(), DmlChannels: []string{reads.VChannel}, Scope: reads.Scope}
	out, err := await(h.SubmitQuerySegments(sq.SQInput[sq.QuerySegmentsInput]{Payload: sq.QuerySegmentsInput{Reads: reads, Plan: plan}}))
	return out.Payload, err
}

func classifySegmentHintMode(h *clusteringpb.VectorSegmentSearchHints, nq int64) string {
	if clusterquery.Empty(h, nq) {
		return "pruned_empty"
	}
	for _, c := range h.GetClusterCounts() {
		if c > 0 {
			return "cluster_list"
		}
	}
	return "unconstrained_fallback"
}
