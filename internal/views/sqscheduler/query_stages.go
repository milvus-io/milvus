package sqscheduler

import (
	"context"

	"github.com/milvus-io/milvus/internal/views/execution"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

type QuerySegmentsInput struct {
	Reads *PinnedSegments
	Plan  *querypb.QueryRequest
}

func (h *SQHandle) SubmitQuerySegments(in SQInput[QuerySegmentsInput]) (*Future[*internalpb.RetrieveResults], error) {
	// Preparation borrows the caller's pinned read set. Shutdown drains it.
	h.scheduler.mu.Lock()
	if err := context.Cause(h.ctx); err != nil {
		h.scheduler.mu.Unlock()
		return nil, err
	}
	h.scheduler.wg.Add(1)
	h.scheduler.mu.Unlock()
	defer h.scheduler.wg.Done()
	reads := in.Payload.Reads
	if reads == nil || len(reads.Segments) == 0 || in.Payload.Plan.GetReq() == nil {
		return nil, h.Fail(invalidStage())
	}
	query, err := execution.PrepareViewQuery(h.ctx, reads.Collection, in.Payload.Plan, reads.Selected())
	if err != nil {
		return nil, h.Fail(err)
	}
	var result *internalpb.RetrieveResults
	finish := func() (*stageRequest, error) {
		var err error
		result, err = query.Finish(h.ctx)
		return nil, err
	}
	reduce := newStageRequest(h.ctx, "query_reduce", 1)
	reduce.visit = func(ctx context.Context, _ int) error { return query.Reduce(ctx) }
	reduce.next = func() (*stageRequest, error) {
		out := query.Output
		if out == nil || out.Fields == nil || out.Fields.Count() == 0 {
			return finish()
		}
		fetch := newStageRequest(h.ctx, "fetch_fields", out.Fields.Count())
		fetch.visit = out.Fields.Fetch
		fetch.next = finish
		return fetch, nil
	}
	scan := newStageRequest(h.ctx, "query", len(reads.Segments))
	scan.visit = query.Scan
	scan.successor = reduce
	reads.Retain()
	scan.release = func() {
		query.Release()
		reads.Release()
	}
	future, err := submitExecution(h, []*stageRequest{scan}, func() *internalpb.RetrieveResults { return result })
	if err != nil {
		scan.release()
	}
	return future, err
}
