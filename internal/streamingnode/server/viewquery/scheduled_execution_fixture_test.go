//go:build test && dynamic

package viewquery

import (
	"context"
	"sort"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/views/segmentscheduler"
	"github.com/milvus-io/milvus/internal/views/viewquery/viewquerytest"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

// NewSegmentTaskExecutor adapts the provider's pinned reads to the node's scheduler.
func NewSegmentTaskExecutor(scheduler *segmentscheduler.SQScheduler) SegmentTaskExecutor {
	return &scheduledExecutor{scheduler: scheduler}
}

type scheduledExecutor struct {
	scheduler *segmentscheduler.SQScheduler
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
	items := make([]segmentscheduler.PinnedSegment, len(handles))
	var releases []func()
	for i, h := range handles {
		items[i].Segment = segs[i]
		if pin, ok := h.(snview.BorrowableGrowingSegmentHandle); ok {
			items[i].ReadIdentity = pin.SearchIdentity()
			releases = append(releases, pin.Borrow())
		}
	}
	reads := segmentscheduler.NewPinnedSegments(coll, req.Scope, req.Req.MvccTimestamp, req.DmlChannels[0], items, func() {
		for _, release := range releases {
			release()
		}
	})
	return viewquerytest.Search(ctx, e.scheduler, reads, req, first.MVCC)
}

func (e *scheduledExecutor) Query(ctx context.Context, selection []snview.SNQuerySegmentTask) (*internalpb.RetrieveResults, error) {
	collection, selected, handles := queryExecutionScope(selection)
	first := selection[0]
	req := buildSNQueryRequest(first.Request, first.MVCC, first.VChannel, handles)
	coll, segs, err := buildGrowingQueryTaskInputs(collection, selected, req)
	if err != nil {
		return nil, err
	}
	items := make([]segmentscheduler.PinnedSegment, len(handles))
	for i, seg := range segs {
		items[i].Segment = seg
	}
	reads := segmentscheduler.NewPinnedSegments(coll, req.Scope, req.Req.MvccTimestamp, req.DmlChannels[0], items, nil)
	return viewquerytest.Query(ctx, e.scheduler, reads, req, first.MVCC)
}
