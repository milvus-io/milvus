package sqscheduler

import (
	"context"
	"sync/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/execution"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

type QuerySegmentsInput struct {
	Reads *PinnedSegments
	Plan  *querypb.QueryRequest
}
type QueryCandidates struct {
	query  *execution.ViewQuery
	reads  *PinnedSegments
	refs   atomic.Int64
	result *internalpb.RetrieveResults
}

func (q *QueryCandidates) drop() {
	if q.refs.Add(-1) == 0 {
		q.query.Release()
		q.reads.Release()
	}
}

func (h *SQHandle) SubmitQuerySegments(in SQInput[QuerySegmentsInput]) (*Future[*QueryCandidates], error) {
	// Preparation borrows the caller's pinned read set before the stage
	// acquires its own reference. Shutdown also drains this interval.
	h.mu.Lock()
	if err := context.Cause(h.ctx); err != nil {
		h.mu.Unlock()
		return nil, err
	}
	h.scheduler.wg.Add(1)
	h.mu.Unlock()
	defer h.scheduler.wg.Done()
	reads := in.Payload.Reads
	if reads == nil || len(reads.Segments) == 0 || in.Payload.Plan.GetReq() == nil {
		return nil, h.Fail(invalidStage())
	}
	query, err := execution.PrepareViewQuery(h.ctx, reads.Collection, in.Payload.Plan, reads.selected())
	if err != nil {
		return nil, h.Fail(err)
	}
	q := &QueryCandidates{query: query, reads: reads.Retain()}
	q.refs.Store(2)
	h.own(q.drop)
	return submitWork(newStageRequest(h.ctx, "query", len(reads.Segments)), h.scheduler, h, false, false, q.query.Scan, func() *QueryCandidates { return q }, q.drop)
}

type QueryRows struct{ *QueryCandidates }

func (q QueryRows) NeedsFetch() bool {
	out := q.query.Output
	return out != nil && out.Fields != nil && out.Fields.Count() > 0
}

func (q QueryRows) submitFields(h *SQHandle) (*Future[[]*schemapb.FieldData], error) {
	fields := q.query.Output.Fields
	count := fields.Count()
	visit := finishAfterVisits(count, fields.Fetch, q.finish)
	return queryPhase(h, q.QueryCandidates, "fetch_fields", count, visit, func() []*schemapb.FieldData { return q.result.GetFieldsData() })
}

func (q QueryRows) finish(ctx context.Context) (err error) {
	q.result, err = q.query.Finish(ctx)
	return err
}

// Result is available after reduction and any required field reads.
func (q QueryRows) Result() *internalpb.RetrieveResults { return q.result }

func queryPhase[T any](h *SQHandle, q *QueryCandidates, op string, count int, visit func(context.Context, int) error, result func() T) (*Future[T], error) {
	if err := h.retain(&q.refs); err != nil {
		return nil, err
	}
	return submitWork(newStageRequest(h.ctx, op, count), h.scheduler, h, true, false, visit, result, q.drop)
}

func (h *SQHandle) SubmitQueryReduce(in SQInput[*QueryCandidates]) (*Future[QueryRows], error) {
	rows := QueryRows{in.Payload}
	return queryPhase(h, in.Payload, "query_reduce", 1, func(ctx context.Context, _ int) error {
		if err := rows.query.Reduce(ctx); err != nil {
			return err
		}
		if rows.NeedsFetch() {
			return nil
		}
		return rows.finish(ctx)
	}, func() QueryRows { return rows })
}
