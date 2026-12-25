package sqscheduler

import (
	"context"

	"github.com/pingcap/failpoint"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/execution"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type SearchSegmentsInput struct {
	// Ownership of Prepared transfers on successful submission.
	Prepared *execution.PreparedViewSearch
	Reads    *PinnedSegments
	Plan     *querypb.SearchRequest
}

// One subquery owns its operators, pinned inputs and final result position.
type searchState struct {
	ctx      context.Context
	reads    *PinnedSegments
	prepared *execution.PreparedViewSearch
	parts    []*execution.ViewSearchPart
	hits     *execution.ViewSearchHits
	result   **internalpb.SearchResults
	advanced bool
}

func (b *searchState) release() {
	if b.hits != nil {
		b.hits.Release()
	}
	for _, part := range b.parts {
		part.Release()
	}
	b.prepared.Release()
	b.reads.Release()
}

// SubmitSearches admits all executable subqueries together. Only the final
// future is exposed; its results have the same order as the prepared inputs.
func (h *SQHandle) SubmitSearches(inputs []SearchSegmentsInput, advanced bool) (*Future[[]*internalpb.SearchResults], error) {
	if len(inputs) == 0 {
		return nil, h.Fail(invalidStage())
	}
	for _, in := range inputs {
		if in.Reads == nil || len(in.Reads.Segments) == 0 || in.Plan.GetReq() == nil || in.Prepared == nil {
			return nil, h.Fail(invalidStage())
		}
	}
	results := make([]*internalpb.SearchResults, len(inputs))
	requests := make([]*stageRequest, len(inputs))
	for i, in := range inputs {
		b := &searchState{
			ctx: h.ctx, reads: in.Reads.Retain(), prepared: in.Prepared,
			parts:  make([]*execution.ViewSearchPart, len(in.Reads.Segments)),
			result: &results[i], advanced: advanced,
		}
		for j := range b.parts {
			b.parts[j] = &execution.ViewSearchPart{}
		}
		requests[i] = b.scan(in.Plan)
	}
	future, err := submitExecution(h, requests, func() []*internalpb.SearchResults { return results })
	if err != nil {
		for _, in := range inputs {
			in.Reads.Release()
		}
	}
	return future, err
}

func (b *searchState) scan(plan *querypb.SearchRequest) *stageRequest {
	r := newStageRequest(b.ctx, "search", len(b.parts))
	r.gpu = !plan.GetFilterOnly() && b.reads.Collection.IsGpuIndex()
	r.search = &scheduledSearch{reads: b.reads, req: plan, state: b}
	r.search.prepare()
	// A merged scan inherits only its leader's context and shares errors.
	// Keep an armed branch out of the merge index in either queue order.
	if r.search.pendingReads > 0 && segments.HybridNativeCheckpointArmed(r.ctx) {
		r.search.pendingReads = 0
	}
	r.release = b.release
	failpoint.Inject("rrGroup", func(enabled failpoint.Value) {
		if enabled == true {
			rrWatch(r)
		}
	})
	r.visit = func(ctx context.Context, i int) error {
		r.traceScanStart()
		return b.parts[i].Scan(ctx, b.prepared, []segments.Segment{b.reads.Segments[i].Segment}, r.search.deferRefine)
	}
	r.next = func() (*stageRequest, error) {
		switch {
		case plan.GetFilterOnly():
			return nil, b.storeResult(execution.ViewFilterResult(b.parts))
		case r.search.deferRefine:
			return b.phase("refine_selection", 1, func(ctx context.Context, _ int) error { return execution.SelectViewRefineCandidates(ctx, b.parts) }, b.refine), nil
		default:
			return b.reduce(), nil
		}
	}
	return r
}

func scanMergedSegment(ctx context.Context, members []*stageTask) ([]error, error) {
	inputs := make([]execution.SegmentSearchMember, len(members))
	for i, e := range members {
		e.request.traceScanStart()
		scan := e.request.search
		b := scan.state
		inputs[i] = execution.SegmentSearchMember{Context: e.request.ctx, Input: b.prepared, Part: b.parts[e.index], DeferExport: scan.deferRefine}
	}
	head := members[0]
	failpoint.Inject("rrGroup", func(enabled failpoint.Value) {
		if enabled == true {
			if err := rrExecute(ctx, members); err != nil {
				failpoint.Return(nil, err)
			}
		}
	})
	return execution.ScanMergedViewSegment(ctx, head.request.search.reads.Segments[head.index].Segment, inputs)
}

func (b *searchState) phase(name string, count int, visit func(context.Context, int) error, next func() *stageRequest) *stageRequest {
	r := newStageRequest(b.ctx, name, count)
	r.visit = visit
	r.then(next)
	return r
}

func (b *searchState) refine() *stageRequest {
	r := b.phase("local_refine", len(b.parts), func(ctx context.Context, i int) error { return b.parts[i].Refine(ctx) }, b.reduce)
	r.gpu = b.reads.Collection.IsGpuIndex()
	return r
}

func (b *searchState) reduce() *stageRequest {
	r := newStageRequest(b.ctx, "search_reduce", 1)
	r.visit = func(ctx context.Context, _ int) (err error) {
		b.hits, err = execution.ReduceViewSearch(ctx, b.parts)
		return err
	}
	r.next = func() (*stageRequest, error) {
		if !b.hits.NeedsRerank() {
			return b.fetchOrEncode()
		}
		if n := b.hits.L1InputCount(); n > 0 {
			return b.phase("rerank_inputs", n, b.hits.FetchL1Input, b.rerank), nil
		}
		return b.rerank(), nil
	}
	return r
}

func (b *searchState) rerank() *stageRequest {
	r := newStageRequest(b.ctx, "rerank", 1)
	r.visit = func(ctx context.Context, _ int) error { return b.hits.Rerank(ctx) }
	r.next = b.fetchOrEncode
	return r
}

// Encode on the worker that produces the final hits or assembles their fields.
func (b *searchState) fetchOrEncode() (*stageRequest, error) {
	n := b.hits.FetchCount()
	if n == 0 {
		return nil, b.encode()
	}
	r := newStageRequest(b.ctx, "fetch_fields", n)
	r.visit = b.hits.Fetch
	r.next = func() (*stageRequest, error) {
		if err := b.hits.AssembleFields(b.ctx); err != nil {
			return nil, err
		}
		return nil, b.encode()
	}
	return r, nil
}

func (b *searchState) encode() error {
	if err := context.Cause(b.ctx); err != nil {
		return err
	}
	results, err := b.hits.Results(b.ctx)
	if err != nil {
		return err
	}
	return b.storeResult(results[0])
}

func (b *searchState) storeResult(result *internalpb.SearchResults) error {
	*b.result = result
	if b.advanced {
		return merr.Error(result.GetStatus())
	}
	return nil
}
