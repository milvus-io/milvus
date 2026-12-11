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
	query, err := execution.PrepareViewQuery(h.ctx, reads.Collection, in.Payload.Plan, reads.Selected())
	if err != nil {
		return nil, h.Fail(err)
	}
	var result *internalpb.RetrieveResults
	finish := func(ctx context.Context) (err error) {
		result, err = query.Finish(ctx)
		return err
	}
	reduce := newStageRequest(h.ctx, "query_reduce", 1)
	reduce.visit = func(ctx context.Context, _ int) error {
		if err := query.Reduce(ctx); err != nil {
			return err
		}
		out := query.Output
		if out == nil || out.Fields == nil || out.Fields.Count() == 0 {
			return finish(ctx)
		}
		n := out.Fields.Count()
		fetch := newStageRequest(h.ctx, "fetch_fields", n)
		fetch.visit = finishAfterVisits(n, out.Fields.Fetch, finish)
		reduce.successor = fetch
		return nil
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
