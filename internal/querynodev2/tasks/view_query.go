package tasks

import (
	"context"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

type ViewQuery struct {
	chain    *segments.QueryScan
	Output   *segments.QueryOutputPlan
	task     *QueryTask
	plan     *segcore.RetrievePlan
	selected []segments.Segment
	results  []segments.RetrieveSegmentResult
	read     func(context.Context, segments.Segment) (segments.RetrieveSegmentResult, error)
}

func (t *QueryTask) PrepareViewQuery(selected []segments.Segment) (*ViewQuery, error) {
	if t.scheduleSpan != nil {
		t.scheduleSpan.End()
	}
	if err := t.PreExecute(); err != nil {
		return nil, err
	}
	plan, err := t.prepareRetrieve()
	if err != nil {
		return nil, err
	}
	q := &ViewQuery{task: t, plan: plan, selected: selected, results: make([]segments.RetrieveSegmentResult, len(selected)), read: segments.NewSegmentRetriever(t.req, plan, len(selected), selected[0].Type(), false)}
	if t.queryChain != nil {
		q.chain, err = segments.PrepareQueryScan(t.req, t.collection.Schema(), t.queryChain, q.results, plan)
		if err != nil {
			plan.Delete()
			return nil, err
		}
	}
	return q, nil
}

func (q *ViewQuery) Scan(ctx context.Context, i int) error {
	res, err := segments.RetrievePinned(ctx, q.selected[i], q.read)
	q.results[i] = res
	if err == nil && q.chain != nil {
		return q.chain.Scan(ctx, i)
	}
	return err
}

func (q *ViewQuery) Reduce(ctx context.Context) error {
	t := q.task
	t.ctx = ctx
	var err error
	switch {
	case q.chain != nil:
		q.Output, err = q.chain.Reduce(ctx)
	case q.plan.IsIgnoreNonPk():
		q.Output, err = segments.PrepareQueryFields(ctx, t.req, t.collection.Schema(), q.results, q.plan)
	default:
		return t.reduceRetrieved(q.results, q.plan, t.tr)
	}
	return err
}

func (q *ViewQuery) Finish(ctx context.Context) (*internalpb.RetrieveResults, error) {
	if q.Output != nil {
		res, err := q.Output.Finish(ctx)
		if err != nil {
			return nil, err
		}
		if err := q.task.finishRetrieve(res, nil, q.selected, q.plan, q.task.tr); err != nil {
			return nil, err
		}
	}
	return q.task.Result(), nil
}

func (q *ViewQuery) Release() {
	if q.Output != nil {
		q.Output.Release()
	}
	if q.chain != nil {
		q.chain.Release()
	}
	segments.ReleaseRecords(q.results)
	q.plan.Delete()
}
