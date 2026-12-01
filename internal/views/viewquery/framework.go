package viewquery

import (
	"context"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/querynodev2/tasks"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	sq "github.com/milvus-io/milvus/internal/views/segmentscheduler"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type execution struct {
	provider  SegmentHandleProvider
	optimizer optimizer.LocalOptimizer
	scheduler *sq.SQScheduler
}

func NewFramework(provider SegmentHandleProvider, optimizer optimizer.LocalOptimizer, scheduler *sq.SQScheduler) *Framework {
	return &Framework{execution: &execution{provider, optimizer, scheduler}}
}

func (f *execution) statistics(ctx context.Context, req *viewpb.StatisticsOnViewRequest) (int64, error) {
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

func (f *execution) search(ctx context.Context, req *viewpb.SearchOnViewRequest) (_ *internalpb.SearchResults, err error) {
	timer := workerQueryTotal.Begin()
	defer timer.EndError(&err)
	input := req.LegacyReq
	requests := []*internalpb.SearchRequest{input}
	if input.IsAdvanced {
		if len(req.SubSelections) != 0 && len(req.SubSelections) != len(input.SubReqs) {
			return nil, merr.WrapErrServiceInternalMsg("hybrid segment selections do not match subrequests")
		}
		requests, err = BuildSubSearchRequests(input)
		if err != nil {
			return nil, err
		}
	} else {
		requests[0] = proto.CloneOf(input)
	}
	results := make([]*internalpb.SearchResults, len(requests))
	scans := make([]*sq.Future[sq.SearchCandidates], len(requests))
	pruned := make([][]int64, len(requests))
	var h *sq.SQHandle
	defer func() {
		if h != nil {
			h.Close()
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
		acquire := workerQueryAcquire.Begin()
		reads, excluded, err := optimizeAndPin(ctx, f.provider, scope, search, f.optimizer.OptimizeSearch, req.ExecutionOptions.GetFilterOnly())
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
		// The submit retains the read set before acknowledging admission.
		scans[i], err = func() (*sq.Future[sq.SearchCandidates], error) {
			defer reads.Release()
			if h == nil {
				begin, err := f.scheduler.BeginSQ(ctx, sq.SQInput[sq.SQMeta]{Payload: sq.SQMeta{Operation: "search", RequestID: input.ReqID, Username: input.Username}})
				if err != nil {
					return nil, err
				}
				h = begin.Payload
			}
			search.MvccTimestamp = reads.ReadTimestamp
			plan := &querypb.SearchRequest{Req: search, SegmentIDs: reads.IDs(), DmlChannels: []string{reads.VChannel}, Scope: reads.Scope, FilterOnly: req.ExecutionOptions.GetFilterOnly(), EnableExprCache: req.ExecutionOptions.GetEnableExprCache()}
			prepared, err := tasks.PrepareViewSearch(ctx, reads.Collection, plan, f.scheduler.NodeID())
			if err != nil {
				return nil, err
			}
			future, err := h.SubmitSearchSegments(sq.SQInput[sq.SearchSegmentsInput]{Payload: sq.SearchSegmentsInput{Reads: reads, Plan: plan, MVCC: req.Mvcc, Prepared: prepared}})
			if err != nil {
				prepared.Release()
			}
			return future, err
		}()
		if err != nil {
			return nil, err
		}
	}
	execute := workerQueryExecute.Begin()
	defer execute.EndError(&err)
	for i, scan := range scans {
		if scan == nil {
			continue
		}
		results[i], err = finishSearch(h, scan)
		if err != nil {
			return nil, err
		}
		if input.IsAdvanced && !merr.Ok(results[i].GetStatus()) {
			return nil, merr.Error(results[i].GetStatus())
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
		return assembleAdvancedSearchResults(results), nil
	}
	return results[0], nil
}

func await[T any](f *sq.Future[T], err error) (out sq.SQOutput[T], _ error) {
	if err != nil {
		return out, err
	}
	return f.Await()
}

func (f *execution) query(ctx context.Context, req *viewpb.QueryOnViewRequest) (*internalpb.RetrieveResults, error) {
	in := req.LegacyReq
	scope := readScope(req.ShardId, req.Version, req.Mvcc, in.PartitionIDs)
	scope.SchemaVersion = &in.SchemaVersion
	scope.Selection = req.SegmentSelection
	query := proto.CloneOf(in)
	reads, _, err := optimizeAndPin(ctx, f.provider, scope, query, f.optimizer.OptimizeRetrieve, false)
	if err != nil {
		return nil, err
	}
	defer reads.Release()
	if len(reads.Segments) == 0 {
		return emptyQueryResults(), nil
	}
	query.MvccTimestamp = reads.ReadTimestamp
	plan := &querypb.QueryRequest{Req: query, SegmentIDs: reads.IDs(), DmlChannels: []string{reads.VChannel}, Scope: reads.Scope}
	begin, err := f.scheduler.BeginSQ(ctx, sq.SQInput[sq.SQMeta]{Payload: sq.SQMeta{Operation: "query", RequestID: query.ReqID, Username: query.Username}})
	if err != nil {
		return nil, err
	}
	h := begin.Payload
	defer h.Close()
	rows, err := await(h.SubmitQuerySegments(sq.SQInput[sq.QuerySegmentsInput]{Payload: sq.QuerySegmentsInput{Reads: reads, Plan: plan}}))
	if err != nil {
		return nil, err
	}
	reduced, err := await(h.SubmitQueryReduce(sq.SQInput[*sq.QueryCandidates]{Payload: rows.Payload}))
	if err != nil {
		return nil, err
	}
	if reduced.Payload.NeedsFetch() {
		_, err := await(h.SubmitFetchFields(sq.SQInput[sq.FieldSelection]{Payload: reduced.Payload}))
		return reduced.Payload.Result(), err
	}
	out, err := await(h.SubmitQueryResult(sq.SQInput[sq.QueryRows]{Payload: reduced.Payload}))
	return out.Payload, err
}

func finishSearch(h *sq.SQHandle, scan *sq.Future[sq.SearchCandidates]) (*internalpb.SearchResults, error) {
	candidates, err := scan.Await()
	if err != nil {
		return nil, err
	}
	if filter := candidates.Payload.FilterResult(); filter != nil {
		return filter, nil
	}
	if candidates.Payload.NeedsLocalRefine() {
		selected, err := await(h.SubmitRefineSelection(sq.SQInput[sq.SearchCandidates]{Payload: candidates.Payload}))
		if err != nil {
			return nil, err
		}
		candidates, err = await(h.SubmitLocalRefine(sq.SQInput[sq.RefineSelection]{Payload: selected.Payload}))
		if err != nil {
			return nil, err
		}
	}
	hits, err := await(h.SubmitSearchReduce(sq.SQInput[sq.SearchCandidates]{Payload: candidates.Payload}))
	if err != nil {
		return nil, err
	}
	if hits.Payload.NeedsRerank() {
		if _, err := await(h.SubmitRerankInputs(sq.SQInput[sq.SearchHits]{Payload: hits.Payload})); err != nil {
			return nil, err
		}
		hits, err = await(h.SubmitRerank(sq.SQInput[sq.SearchHits]{Payload: hits.Payload}))
		if err != nil {
			return nil, err
		}
	}
	if hits.Payload.NeedsFetch() {
		if _, err = await(h.SubmitFetchFields(sq.SQInput[sq.FieldSelection]{Payload: hits.Payload})); err != nil {
			return nil, err
		}
	}
	out, err := await(h.SubmitSearchResult(sq.SQInput[sq.SearchHits]{Payload: hits.Payload}))
	return out.Payload, err
}
