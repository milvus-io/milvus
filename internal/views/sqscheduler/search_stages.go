package sqscheduler

import (
	"context"
	"sync/atomic"

	"github.com/pingcap/failpoint"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/execution"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

type SearchSegmentsInput struct {
	// Ownership transfers on successful submission.
	Prepared *execution.PreparedViewSearch
	Reads    *PinnedSegments
	Plan     *querypb.SearchRequest
}

type SearchCandidates struct {
	state *searchState
}

// NeedsLocalRefine reports whether selection and refinement remain after the scan.
func (c SearchCandidates) NeedsLocalRefine() bool { return c.state.deferRefine }

func (c SearchCandidates) FilterResult() *internalpb.SearchResults { return c.state.filterResult }

type SearchHits struct {
	SearchCandidates
	hits *execution.ViewSearchHits
	// ReadyResult is populated when reduction also completed the response.
	ReadyResult *internalpb.SearchResults
}
type (
	RefineSelection struct{ SearchCandidates }
	searchState     struct {
		reads    *PinnedSegments
		prepared *execution.PreparedViewSearch
		parts    []*execution.ViewSearchPart
		refs     atomic.Int64

		deferRefine  bool
		filterResult *internalpb.SearchResults
		filterScans  atomic.Int64
		hits         *execution.ViewSearchHits
	}
)

func (b *searchState) drop() {
	if b.refs.Add(-1) != 0 {
		return
	}
	if b.hits != nil {
		b.hits.Release()
	}
	for _, p := range b.parts {
		p.Release()
	}
	b.prepared.Release()
	b.reads.Release()
}

func (h *SQHandle) SubmitSearchSegments(input SQInput[SearchSegmentsInput]) (*Future[SearchCandidates], error) {
	futures, err := h.SubmitSubSearchSegments(SQInput[[]SearchSegmentsInput]{Payload: []SearchSegmentsInput{input.Payload}})
	if err != nil {
		return nil, err
	}
	return futures[0], nil
}

// SubmitSubSearchSegments transfers all prepared plans together on success.
// Futures correspond to the input order, independently of dispatch or completion.
func (h *SQHandle) SubmitSubSearchSegments(input SQInput[[]SearchSegmentsInput]) ([]*Future[SearchCandidates], error) {
	inputs := input.Payload
	if len(inputs) == 0 {
		return nil, h.Fail(invalidStage())
	}
	for _, in := range inputs {
		if in.Reads == nil || len(in.Reads.Segments) == 0 || in.Plan.GetReq() == nil || in.Prepared == nil {
			return nil, h.Fail(invalidStage())
		}
	}
	requests := make([]*stageRequest, len(inputs))
	for i, in := range inputs {
		requests[i] = h.searchRequest(in)
	}
	stages, err := h.scheduler.submitBatch(h, requests)
	if err != nil {
		for _, in := range inputs {
			in.Reads.Release()
		}
		return nil, err
	}
	futures := make([]*Future[SearchCandidates], len(inputs))
	for i, r := range requests {
		h.own(r.search.candidate.state.drop)
		futures[i] = &Future[SearchCandidates]{stage: stages[i], result: func() SearchCandidates { return r.search.candidate }}
	}
	return futures, nil
}

func (h *SQHandle) searchRequest(in SearchSegmentsInput) *stageRequest {
	reads, req := in.Reads, in.Plan
	r := newStageRequest(h.ctx, "search", len(reads.Segments))
	r.gpu = !req.GetFilterOnly() && reads.Collection.IsGpuIndex()
	r.search = &scheduledSearch{reads: reads, req: req}
	r.search.prepare()
	b := &searchState{prepared: in.Prepared, reads: reads.Retain(), deferRefine: r.search.deferRefine, parts: make([]*execution.ViewSearchPart, len(reads.Segments))}
	b.refs.Store(2) // scan stage and handle
	for i := range b.parts {
		b.parts[i] = &execution.ViewSearchPart{}
	}
	r.search.candidate = SearchCandidates{state: b}
	r.release = b.drop
	// Wrap the final scan release so both member completion and b.drop run.
	failpoint.Inject("rrGroup", func(enabled failpoint.Value) {
		if enabled == true {
			rrWatch(r)
		}
	})

	if req.GetFilterOnly() {
		b.filterScans.Store(int64(len(b.parts)))
	}
	r.visit = func(ctx context.Context, i int) error {
		err := b.parts[i].Scan(ctx, b.prepared, []segments.Segment{reads.Segments[i].Segment}, b.deferRefine)
		if err == nil && req.GetFilterOnly() {
			b.finishFilterScan()
		}
		return err
	}
	return r
}

// The last physical worker assembles this logical request's segment counts.
func (b *searchState) finishFilterScan() {
	if b.filterScans.Add(-1) == 0 {
		b.filterResult = execution.ViewFilterResult(b.parts)
	}
}

// The membership and local ordinal of a physical scan may differ for every segment.
func scanMergedSegment(ctx context.Context, members []*stageTask) ([]error, error) {
	inputs := make([]execution.SegmentSearchMember, len(members))
	for i, entry := range members {
		b := entry.request.search.candidate.state
		inputs[i] = execution.SegmentSearchMember{Context: entry.request.ctx, Input: b.prepared, Part: b.parts[entry.index], DeferExport: b.deferRefine}
	}
	head := members[0]
	b := head.request.search.candidate.state
	failpoint.Inject("rrGroup", func(enabled failpoint.Value) {
		if enabled == true {
			if err := rrExecute(ctx, members); err != nil {
				failpoint.Return(nil, err)
			}
		}
	})
	memberErrors, err := execution.ScanMergedViewSegment(ctx, b.reads.Segments[head.index].Segment, inputs)
	if err == nil && head.request.search.req.GetFilterOnly() {
		for _, entry := range members {
			entry.request.search.candidate.state.finishFilterScan()
		}
	}
	return memberErrors, err
}

func searchPhase[T any](h *SQHandle, b *searchState, name string, count int, visit func(context.Context, int) error, result func() T) (*Future[T], error) {
	if err := h.retain(&b.refs); err != nil {
		return nil, err
	}
	// Exact-distance refinement can call back into the vector index.
	gpu := name == "local_refine" && b.reads.Collection.IsGpuIndex()
	return submitWork(newStageRequest(h.ctx, name, count), h.scheduler, h, true, gpu, visit, result, b.drop)
}
func emptyValue() struct{} { return struct{}{} }
func project[A, B any](f *Future[A], err error, convert func(A) B) (*Future[B], error) {
	if err != nil {
		return nil, err
	}
	return &Future[B]{stage: f.stage, result: func() B { return convert(f.result()) }}, nil
}

func (h *SQHandle) SubmitRefineSelection(in SQInput[SearchCandidates]) (*Future[RefineSelection], error) {
	c := in.Payload
	b := c.state
	f, err := searchPhase(h, b, "refine_selection", 1, func(ctx context.Context, _ int) error { return execution.SelectViewRefineCandidates(ctx, b.parts) }, emptyValue)
	return project(f, err, func(struct{}) RefineSelection { return RefineSelection{c} })
}

// SubmitLocalRefine refines candidates selected across this worker's segments.
func (h *SQHandle) SubmitLocalRefine(in SQInput[RefineSelection]) (*Future[SearchCandidates], error) {
	c := in.Payload.SearchCandidates
	b := c.state
	f, err := searchPhase(h, b, "local_refine", len(b.parts), func(ctx context.Context, i int) error { return b.parts[i].Refine(ctx) }, emptyValue)
	return project(f, err, func(struct{}) SearchCandidates { return c })
}

func (h *SQHandle) SubmitSearchReduce(in SQInput[SearchCandidates]) (*Future[SearchHits], error) {
	c := in.Payload
	b := c.state

	hits := SearchHits{SearchCandidates: c}
	return searchPhase(h, b, "search_reduce", 1, func(ctx context.Context, _ int) (err error) {
		b.hits, err = execution.ReduceViewSearch(ctx, b.parts)
		if err != nil {
			return err
		}
		hits.hits = b.hits
		if !hits.NeedsRerank() && !hits.NeedsFetch() {
			// Observe RPC cancellation before starting encoding in the same slot.
			hits.ReadyResult, err = hits.encode(h.ctx)
		}
		return err
	}, func() SearchHits { return hits })
}
func (h SearchHits) NeedsFetch() bool { return h.hits.FetchCount() > 0 }

// FieldSelection is produced by either reduce stage and retains its output order.
type FieldSelection interface {
	submitFields(*SQHandle) (*Future[[]*schemapb.FieldData], error)
}

func (h *SQHandle) SubmitFetchFields(in SQInput[FieldSelection]) (*Future[[]*schemapb.FieldData], error) {
	return in.Payload.submitFields(h)
}

func (hits SearchHits) submitFields(h *SQHandle) (*Future[[]*schemapb.FieldData], error) {
	b := hits.state
	count := hits.hits.FetchCount()
	visit := finishAfterVisits(count, hits.hits.Fetch, hits.hits.AssembleFields)
	f, err := searchPhase(h, b, "fetch_fields", count, visit, emptyValue)
	return project(f, err, func(struct{}) []*schemapb.FieldData { return hits.hits.Fields(0) })
}

func (h *SQHandle) SubmitSearchResult(in SQInput[SearchHits]) (*Future[*internalpb.SearchResults], error) {
	hits := in.Payload
	var result *internalpb.SearchResults
	return searchPhase(h, hits.state, "search_encode", 1, func(ctx context.Context, _ int) (err error) {
		result, err = hits.encode(ctx)
		return err
	}, func() *internalpb.SearchResults { return result })
}

func (hits SearchHits) encode(ctx context.Context) (*internalpb.SearchResults, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	results, err := hits.hits.Results(ctx)
	if err != nil {
		return nil, err
	}
	return results[0], nil
}

func (h SearchHits) NeedsRerank() bool { return h.hits.NeedsRerank() }
func (h SearchHits) NeedsRerankInputs() bool {
	return h.NeedsRerank() && h.hits.L1InputCount() > 0
}

func (h *SQHandle) SubmitRerankInputs(in SQInput[SearchHits]) (*Future[struct{}], error) {
	hits := in.Payload
	return searchPhase(h, hits.state, "rerank_inputs", hits.hits.L1InputCount(), hits.hits.FetchL1Input, emptyValue)
}

func (h *SQHandle) SubmitRerank(in SQInput[SearchHits]) (*Future[SearchHits], error) {
	hits := in.Payload
	f, err := searchPhase(h, hits.state, "rerank", 1, func(ctx context.Context, _ int) error { return hits.hits.Rerank(ctx) }, emptyValue)
	return project(f, err, func(struct{}) SearchHits { return hits })
}
