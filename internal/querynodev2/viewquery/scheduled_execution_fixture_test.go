//go:build test && dynamic

package viewquery

import (
	"context"
	"sort"

	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewquery/viewquerytest"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

// NewSegmentTaskExecutor adapts the provider's pinned reads to the node's scheduler.
func NewSegmentTaskExecutor(scheduler *sqscheduler.SQScheduler) SegmentTaskExecutor {
	return &scheduledExecutor{scheduler: scheduler}
}

type scheduledExecutor struct {
	scheduler *sqscheduler.SQScheduler
}

func (e *scheduledExecutor) Search(ctx context.Context, selection []qnview.QNSearchSegmentTask) (*internalpb.SearchResults, error) {
	// Providers may enumerate pinned handles in different orders.
	sort.Slice(selection, func(i, j int) bool { return selection[i].Handle.ID() < selection[j].Handle.ID() })
	collection, selected, handles, err := searchExecutionScope(selection)
	if err != nil {
		return nil, err
	}
	first := selection[0]
	req := buildQNSearchRequest(first.Request, handles)
	req.FilterOnly = first.Options.GetFilterOnly()
	req.EnableExprCache = first.Options.GetEnableExprCache()
	items := make([]sqscheduler.PinnedSegment, len(handles))
	var releases []func()
	for i, h := range handles {
		items[i].Segment = selected[i]
		if id := qnview.SearchReadIdentity(h); id != (qnview.SegmentReadIdentity{}) {
			items[i].ReadIdentity = id
			releases = append(releases, qnview.BorrowSearchHandle(h))
		}
	}
	reads := sqscheduler.NewPinnedSegments(collection, req.Scope, first.MVCC.GetTransformingTimetick(), req.DmlChannels[0], items, func() {
		for _, release := range releases {
			release()
		}
	})
	return viewquerytest.Search(ctx, e.scheduler, reads, req, first.MVCC)
}

func (e *scheduledExecutor) Query(ctx context.Context, selection []qnview.QNQuerySegmentTask) (*internalpb.RetrieveResults, error) {
	collection, selected, handles, err := queryExecutionScope(selection)
	if err != nil {
		return nil, err
	}
	first := selection[0]
	req := buildQNQueryRequest(first.Request, first.MVCC, handles)
	items := make([]sqscheduler.PinnedSegment, len(handles))
	for i, seg := range selected {
		items[i].Segment = seg
	}
	reads := sqscheduler.NewPinnedSegments(collection, req.Scope, req.Req.MvccTimestamp, req.DmlChannels[0], items, nil)
	return viewquerytest.Query(ctx, e.scheduler, reads, req, first.MVCC)
}
