package viewquery

import (
	"context"
	"sort"

	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/views/segmentscheduler"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

// NewSegmentTaskExecutor adapts the provider's pinned reads to the node's scheduler.
func NewSegmentTaskExecutor(scheduler *segmentscheduler.SegmentSQScheduler) SegmentTaskExecutor {
	return &scheduledExecutor{scheduler: scheduler}
}

type scheduledExecutor struct {
	scheduler *segmentscheduler.SegmentSQScheduler
}

func (e *scheduledExecutor) Search(ctx context.Context, selection []qnview.QNSearchSegmentTask) (*internalpb.SearchResults, error) {
	// Providers may enumerate pinned handles in different orders.
	sort.Slice(selection, func(i, j int) bool { return selection[i].Handle.ID() < selection[j].Handle.ID() })
	collection, selected, handles, err := searchExecutionScope(selection)
	if err != nil {
		return nil, err
	}
	first := selection[0]
	req := buildQNSearchRequest(first.Request, first.MVCC, handles)
	req.FilterOnly = first.Options.GetFilterOnly()
	req.EnableExprCache = first.Options.GetEnableExprCache()
	return e.scheduler.Search(ctx, collection, selected, req, first.MVCC, func(i int) segmentscheduler.SearchPin {
		h := handles[i]
		if id := qnview.SearchReadIdentity(h); id != (qnview.SegmentReadIdentity{}) {
			return segmentscheduler.NewSearchPin(id, func() func() { return qnview.BorrowSearchHandle(h) })
		}
		return segmentscheduler.SearchPin{}
	})
}

func (e *scheduledExecutor) Query(ctx context.Context, selection []qnview.QNQuerySegmentTask) (*internalpb.RetrieveResults, error) {
	collection, selected, handles, err := queryExecutionScope(selection)
	if err != nil {
		return nil, err
	}
	first := selection[0]
	req := buildQNQueryRequest(first.Request, first.MVCC, handles)
	return e.scheduler.Query(ctx, collection, selected, req)
}
