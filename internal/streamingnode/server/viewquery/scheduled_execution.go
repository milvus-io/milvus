package viewquery

import (
	"context"
	"sort"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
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

func (e *scheduledExecutor) Search(ctx context.Context, selection []snview.SNSearchSegmentTask) (*internalpb.SearchResults, error) {
	// Providers may enumerate pinned handles in different orders.
	sort.Slice(selection, func(i, j int) bool { return selection[i].Handle.ID() < selection[j].Handle.ID() })
	collection, selected, handles := searchExecutionScope(selection)
	first := selection[0]
	req := buildSNSearchRequest(first.Request, first.MVCC, first.VChannel, handles)
	req.FilterOnly = first.Options.GetFilterOnly()
	req.EnableExprCache = first.Options.GetEnableExprCache()
	coll, segs, err := buildGrowingSearchTaskInputs(collection, selected, req)
	if err != nil {
		return nil, err
	}
	return e.scheduler.Search(ctx, coll, segs, req, first.MVCC, func(i int) segmentscheduler.SearchPin {
		h := handles[i]
		if pinned, ok := h.(snview.BorrowableGrowingSegmentHandle); ok {
			return segmentscheduler.NewSearchPin(pinned.SearchIdentity(), pinned.Borrow)
		}
		return segmentscheduler.SearchPin{}
	})
}

func (e *scheduledExecutor) Query(ctx context.Context, selection []snview.SNQuerySegmentTask) (*internalpb.RetrieveResults, error) {
	collection, selected, handles := queryExecutionScope(selection)
	first := selection[0]
	req := buildSNQueryRequest(first.Request, first.MVCC, first.VChannel, handles)
	coll, segs, err := buildGrowingQueryTaskInputs(collection, selected, req)
	if err != nil {
		return nil, err
	}
	return e.scheduler.Query(ctx, coll, segs, req)
}
