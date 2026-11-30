package segmentscheduler

import (
	"context"
	"sync/atomic"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/tasks"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type SearchSegmentsInput struct {
	Reads *PinnedSegments
	Plan  *querypb.SearchRequest
	MVCC  *viewpb.QueryPlanMVCC
}

type SearchCandidates struct {
	batch  *searchBatch
	member int
}

func (c SearchCandidates) NeedsGlobalRefine() bool { return c.batch.globalRefine }

func (c SearchCandidates) FilterResult() *internalpb.SearchResults { return c.batch.filterResult }

type SearchHits struct {
	SearchCandidates
	hits *tasks.ViewSearchHits
}
type (
	RefineSelection struct{ SearchCandidates }
	searchBatch     struct {
		reads        *PinnedSegments
		parts        []*tasks.ViewSearchPart
		ctx          context.Context
		cancel       context.CancelCauseFunc
		refs, owners atomic.Int64

		globalRefine bool
		filterResult *internalpb.SearchResults
		refine       sharedStage[struct{}]
		export       sharedStage[struct{}]
		hits         *tasks.ViewSearchHits
		l1inputs     sharedStage[struct{}]
		rerank       sharedStage[struct{}]
		reduce       sharedStage[*tasks.ViewSearchHits]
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
	b.reads.Release()
}

func (h *SQHandle) SubmitSearchSegments(input SQInput[SearchSegmentsInput]) (*Future[SearchCandidates], error) {
	in := input.Payload
	reads, req := in.Reads, in.Plan
	if reads == nil || len(reads.Segments) == 0 || req.GetReq() == nil {
		return nil, invalidStage()
	}
	r := newSQRequest(h.ctx, "search", len(reads.Segments))
	r.gpu = reads.Collection.IsGpuIndex()
	var plan planpb.PlanNode
	_ = proto.Unmarshal(req.Req.SerializedExprPlan, &plan)
	info := plan.GetVectorAnns().GetQueryInfo()
	r.search = &scheduledSearch{h: h, reads: reads, req: req, mvcc: in.MVCC, globalRefine: !req.GetFilterOnly() && info.GetSearchTopkRatio() > 0 && info.GetRefineTopkRatio() > 0}
	if req.Req.Nq < paramtable.Get().QueryNodeCfg.MaxGroupNQ.GetAsInt64() {
		r.search.compat = batchSignature(req, reads.Collection.Schema())
		if r.search.compat != nil {
			for i, seg := range reads.Segments {
				r.entries[i].identity = seg.ReadIdentity
			}
		}
	}
	reads.Retain()
	r.release = reads.Release
	r.bind = h.scheduler.bindSearch
	if err := h.scheduler.submit(r); err != nil {
		reads.Release()
		return nil, err
	}
	return &Future[SearchCandidates]{stage: r, result: func() SearchCandidates { return r.search.candidate }}, nil
}

func (s *SQScheduler) bindSearch(members []*sqRequest) physicalStage {
	owner := members[0].search
	b := &searchBatch{reads: owner.reads.Retain(), parts: make([]*tasks.ViewSearchPart, len(owner.reads.Segments)), globalRefine: owner.globalRefine}
	b.ctx, b.cancel = context.WithCancelCause(context.WithoutCancel(owner.h.ctx))
	b.refs.Store(1 + int64(len(members)))
	b.owners.Store(int64(len(members)))
	for i := range b.parts {
		b.parts[i] = &tasks.ViewSearchPart{}
	}
	requests := make([]*querypb.SearchRequest, len(members))
	var nq int64
	for i, member := range members {
		m := member.search
		member.release()
		member.release = nil
		m.candidate = SearchCandidates{batch: b, member: i}
		requests[i] = m.req
		nq += m.req.Req.Nq
		m.h.own(func() {
			if b.owners.Add(-1) == 0 {
				b.cancel(context.Canceled)
			}
			b.drop()
		})
	}
	s.metrics.SearchGroupSize.WithLabelValues(s.nodeLabel()).Observe(float64(len(requests)))
	s.metrics.SearchGroupNQ.WithLabelValues(s.nodeLabel()).Observe(float64(nq))
	selected := b.reads.selected()
	visit := func(ctx context.Context, i int) error {
		return b.parts[i].Scan(ctx, b.reads.Collection, selected[i:i+1], requests, s.nodeID(), b.globalRefine)
	}
	if owner.req.GetFilterOnly() {
		visit = finishAfterVisits(len(selected), visit, func(context.Context) error {
			b.filterResult = tasks.ViewFilterResult(b.parts)
			return nil
		})
	}
	return physicalStage{release: b.drop, visit: visit}
}

func batchPhase[T any](h *SQHandle, b *searchBatch, stage *sharedStage[T], name string, count int, visit func(context.Context, int) error, result func() T) (*Future[T], error) {
	return stage.join(h, func() (*Future[T], error) {
		if err := h.retain(&b.refs); err != nil {
			return nil, err
		}
		return submitWork(b.ctx, h.scheduler, name, count, true, b.reads.Collection.IsGpuIndex(), visit, result, b.drop)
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
	f, err := batchPhase(h, b, &b.refine, "refine_selection", 1, func(ctx context.Context, _ int) error { return tasks.SelectViewRefineCandidates(ctx, b.parts) }, emptyValue)
	return project(f, err, func(struct{}) RefineSelection { return RefineSelection{c} })
}

func (h *SQHandle) SubmitGlobalRefine(in SQInput[RefineSelection]) (*Future[SearchCandidates], error) {
	c := in.Payload.SearchCandidates
	b := c.batch
	f, err := batchPhase(h, b, &b.export, "global_refine", len(b.parts), func(ctx context.Context, i int) error { return b.parts[i].Refine(ctx) }, emptyValue)
	return project(f, err, func(struct{}) SearchCandidates { return c })
}

func (h *SQHandle) SubmitSearchReduce(in SQInput[SearchCandidates]) (*Future[SearchHits], error) {
	c := in.Payload
	b := c.batch

	f, err := batchPhase(h, b, &b.reduce, "search_reduce", 1, func(ctx context.Context, _ int) (err error) {
		b.hits, err = tasks.ReduceViewSearch(ctx, b.parts)
		return err
	}, func() *tasks.ViewSearchHits { return b.hits })
	return project(f, err, func(v *tasks.ViewSearchHits) SearchHits { return SearchHits{c, v} })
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
