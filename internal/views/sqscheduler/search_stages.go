package sqscheduler

import (
	"context"
	"sync/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/execution"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type SearchSegmentsInput struct {
	// Ownership transfers on successful submission.
	Prepared *execution.PreparedViewSearch
	Reads    *PinnedSegments
	Plan     *querypb.SearchRequest
	MVCC     *viewpb.QueryPlanMVCC
}

type SearchCandidates struct {
	batch  *searchBatch
	member int
}

func (c SearchCandidates) NeedsLocalRefine() bool { return c.batch.localRefine }

func (c SearchCandidates) FilterResult() *internalpb.SearchResults { return c.batch.filterResult }

type SearchHits struct {
	SearchCandidates
	hits *execution.ViewSearchHits
}
type (
	RefineSelection struct{ SearchCandidates }
	searchBatch     struct {
		rank         uint64 // earliest admitted member; persists if that member cancels
		reads        *PinnedSegments
		prepared     *execution.PreparedViewSearch
		parts        []*execution.ViewSearchPart
		ctx          context.Context
		cancel       context.CancelCauseFunc
		refs, owners atomic.Int64

		localRefine  bool
		filterResult *internalpb.SearchResults
		refine       sharedStage[struct{}]
		export       sharedStage[struct{}]
		hits         *execution.ViewSearchHits
		l1inputs     sharedStage[struct{}]
		rerank       sharedStage[struct{}]
		reduce       sharedStage[*execution.ViewSearchHits]
		fetch        sharedStage[struct{}]
		encode       sharedStage[[]*internalpb.SearchResults]
	}
)

func (b *searchBatch) drop() {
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
		futures[i] = &Future[SearchCandidates]{stage: stages[i], result: func() SearchCandidates { return r.search.candidate }}
	}
	return futures, nil
}

func (h *SQHandle) searchRequest(in SearchSegmentsInput) *stageRequest {
	reads, req := in.Reads, in.Plan
	r := newStageRequest(h.ctx, "search", len(reads.Segments))
	r.gpu = reads.Collection.IsGpuIndex()
	r.search = &scheduledSearch{prepared: in.Prepared, h: h, reads: reads, req: req, mvcc: in.MVCC}
	r.search.prepare(reads.Collection.Schema())
	if r.search.compat != nil {
		for i, seg := range reads.Segments {
			r.entries[i].identity = seg.ReadIdentity
		}
	}
	reads.Retain()
	r.release = func() {
		in.Prepared.Release()
		reads.Release()
	}
	r.bind = h.scheduler.bindSearch
	return r
}

func (s *SQScheduler) bindSearch(members []*stageRequest) physicalStage {
	owner := members[0].search
	b := &searchBatch{rank: members[0].group.rank, prepared: owner.prepared, reads: owner.reads, parts: make([]*execution.ViewSearchPart, len(owner.reads.Segments)), localRefine: owner.localRefine}
	b.ctx, b.cancel = context.WithCancelCause(context.WithoutCancel(owner.h.ctx))
	b.refs.Store(1 + int64(len(members)))
	b.owners.Store(int64(len(members)))
	for i := range b.parts {
		b.parts[i] = &execution.ViewSearchPart{}
	}
	var nq int64
	for i, member := range members {
		m := member.search
		// Transfer the representative's pinned reads and native request to the batch.
		if i > 0 {
			b.prepared.AddMember(m.prepared)
			member.release()
		}
		member.release = nil
		m.candidate = SearchCandidates{batch: b, member: i}
		nq += m.req.Req.Nq
		m.h.own(func() {
			if b.owners.Add(-1) == 0 {
				b.cancel(context.Canceled)
			}
			b.drop()
		})
	}
	s.metrics.SearchGroupSize.WithLabelValues(s.nodeLabel()).Observe(float64(len(members)))
	s.metrics.SearchGroupNQ.WithLabelValues(s.nodeLabel()).Observe(float64(nq))
	selected := b.reads.selected()
	visit := func(ctx context.Context, i int) error {
		return b.parts[i].Scan(ctx, b.prepared, selected[i:i+1], b.localRefine)
	}
	if owner.req.GetFilterOnly() {
		visit = finishAfterVisits(len(selected), visit, func(context.Context) error {
			b.filterResult = execution.ViewFilterResult(b.parts)
			return nil
		})
	}
	stage := physicalStage{release: b.drop, visit: visit}
	if len(members) > 1 {
		stage.prepare = b.prepared.PrepareMergedVectors
	}
	return stage
}

func batchPhase[T any](h *SQHandle, b *searchBatch, stage *sharedStage[T], name string, count int, visit func(context.Context, int) error, result func() T) (*Future[T], error) {
	return stage.join(h, func() (*Future[T], error) {
		if err := h.retain(&b.refs); err != nil {
			return nil, err
		}
		r := newStageRequest(b.ctx, name, count)
		r.rank = b.rank
		return submitWork(r, h.scheduler, nil, true, b.reads.Collection.IsGpuIndex(), visit, result, b.drop)
	})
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
	b := c.batch
	f, err := batchPhase(h, b, &b.refine, "refine_selection", 1, func(ctx context.Context, _ int) error { return execution.SelectViewRefineCandidates(ctx, b.parts) }, emptyValue)
	return project(f, err, func(struct{}) RefineSelection { return RefineSelection{c} })
}

// SubmitLocalRefine refines candidates selected across this worker's segments.
func (h *SQHandle) SubmitLocalRefine(in SQInput[RefineSelection]) (*Future[SearchCandidates], error) {
	c := in.Payload.SearchCandidates
	b := c.batch
	f, err := batchPhase(h, b, &b.export, "local_refine", len(b.parts), func(ctx context.Context, i int) error { return b.parts[i].Refine(ctx) }, emptyValue)
	return project(f, err, func(struct{}) SearchCandidates { return c })
}

func (h *SQHandle) SubmitSearchReduce(in SQInput[SearchCandidates]) (*Future[SearchHits], error) {
	c := in.Payload
	b := c.batch

	f, err := batchPhase(h, b, &b.reduce, "search_reduce", 1, func(ctx context.Context, _ int) (err error) {
		b.hits, err = execution.ReduceViewSearch(ctx, b.parts)
		return err
	}, func() *execution.ViewSearchHits { return b.hits })
	return project(f, err, func(v *execution.ViewSearchHits) SearchHits { return SearchHits{c, v} })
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
	b := hits.batch
	count := hits.hits.FetchCount()
	visit := finishAfterVisits(count, hits.hits.Fetch, hits.hits.AssembleFields)
	f, err := batchPhase(h, b, &b.fetch, "fetch_fields", count, visit, emptyValue)
	return project(f, err, func(struct{}) []*schemapb.FieldData { return hits.hits.Fields(hits.member) })
}

func (h *SQHandle) SubmitSearchResult(in SQInput[SearchHits]) (*Future[*internalpb.SearchResults], error) {
	hits := in.Payload
	b := hits.batch
	var results []*internalpb.SearchResults
	f, err := batchPhase(h, b, &b.encode, "search_encode", 1, func(ctx context.Context, _ int) (err error) { results, err = hits.hits.Results(ctx); return err }, func() []*internalpb.SearchResults { return results })
	return project(f, err, func(results []*internalpb.SearchResults) *internalpb.SearchResults { return results[hits.member] })
}

func (h SearchHits) NeedsRerank() bool { return h.hits.NeedsRerank() }
func (h *SQHandle) SubmitRerankInputs(in SQInput[SearchHits]) (*Future[struct{}], error) {
	hits := in.Payload
	return batchPhase(h, hits.batch, &hits.batch.l1inputs, "rerank_inputs", hits.hits.L1InputCount(), hits.hits.FetchL1Input, emptyValue)
}

func (h *SQHandle) SubmitRerank(in SQInput[SearchHits]) (*Future[SearchHits], error) {
	hits := in.Payload
	f, err := batchPhase(h, hits.batch, &hits.batch.rerank, "rerank", 1, func(ctx context.Context, _ int) error { return hits.hits.Rerank(ctx) }, emptyValue)
	return project(f, err, func(struct{}) SearchHits { return hits })
}
