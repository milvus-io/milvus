package execution

import (
	"context"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

type ViewQuery struct {
	chain    *segments.QueryScan
	Output   *segments.QueryOutputPlan
	query    *Query
	plan     *segcore.RetrievePlan
	selected []segments.Segment
	results  []segments.RetrieveSegmentResult
	read     func(context.Context, segments.Segment) (segments.RetrieveSegmentResult, error)
}

func PrepareViewQuery(ctx context.Context, collection *segments.Collection, req *querypb.QueryRequest, selected []segments.Segment) (*ViewQuery, error) {
	t := NewQuery(ctx, collection, req, false)
	if err := t.Prepare(); err != nil {
		return nil, err
	}
	plan, err := t.prepareRetrieve()
	if err != nil {
		return nil, err
	}
	t.readUsage, err = t.collectReadUsage(selected)
	if err != nil {
		plan.Delete()
		return nil, err
	}
	q := &ViewQuery{query: t, plan: plan, selected: selected, results: make([]segments.RetrieveSegmentResult, len(selected)), read: segments.NewSegmentRetriever(t.req, plan, len(selected), selected[0].Type(), false)}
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
	t := q.query
	t.ctx = ctx
	var err error
	switch {
	case q.chain != nil:
		q.Output, err = q.chain.Reduce(ctx)
	case q.plan.IsIgnoreNonPk():
		q.Output, err = segments.PrepareQueryFields(ctx, t.req, t.collection.Schema(), q.results, q.plan, t.plan.GetProjectionItems())
	default:
		return t.reduceRetrieved(nil, q.results, q.plan, t.tr)
	}
	return err
}

func (q *ViewQuery) Finish(ctx context.Context) (*internalpb.RetrieveResults, error) {
	if q.Output != nil {
		res, err := q.Output.Finish(ctx)
		if err != nil {
			return nil, err
		}
		if err := q.query.finishRetrieve(res, nil, q.selected, q.plan, q.query.tr); err != nil {
			return nil, err
		}
	}
	return q.query.Result(), nil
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
