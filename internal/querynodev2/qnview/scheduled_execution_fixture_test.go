//go:build test && dynamic

package qnview_test

import (
	"context"
	"sort"

	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewquery/viewquerytest"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type fakeSealedSegmentHandle struct {
	id      int64
	segment qnview.TransformSegment
}

func (h fakeSealedSegmentHandle) ID() int64                        { return h.id }
func (h fakeSealedSegmentHandle) PartitionID() int64               { return 10 }
func (h fakeSealedSegmentHandle) Segment() qnview.TransformSegment { return h.segment }
func (fakeSealedSegmentHandle) Release()                           {}

type sealedSearchInput struct {
	Handle  qnview.SealedSegmentHandle
	Request *internalpb.SearchRequest
	MVCC    *viewpb.QueryPlanMVCC
	Options *viewpb.SearchExecutionOptions
}
type sealedQueryInput struct {
	Handle  qnview.SealedSegmentHandle
	Request *internalpb.RetrieveRequest
	MVCC    *viewpb.QueryPlanMVCC
}
type sealedStageFixture struct{ scheduler *sqscheduler.SQScheduler }

func pinnedSealedReads(handles []qnview.SealedSegmentHandle, ts uint64, borrow bool) *sqscheduler.PinnedSegments {
	sort.SliceStable(handles, func(i, j int) bool { return handles[i].ID() < handles[j].ID() })
	selected := make([]sqscheduler.PinnedSegment, len(handles))
	var releases []func()
	for i, h := range handles {
		selected[i].Segment = h.Segment().(qnview.ReadableSealedSegment).QuerySegment()
		if id := qnview.SearchReadIdentity(h); id != (qnview.SegmentReadIdentity{}) {
			selected[i].ReadIdentity = id
			if borrow {
				releases = append(releases, qnview.BorrowSearchHandle(h))
			}
		}
	}
	seg := handles[0].Segment().(qnview.ReadableSealedSegment)
	return sqscheduler.NewPinnedSegments(seg.Collection(), querypb.DataScope_Historical, ts, handles[0].Segment().VChannel(), selected, func() {
		for _, release := range releases {
			release()
		}
	})
}

func (f sealedStageFixture) Search(ctx context.Context, in []sealedSearchInput) (*internalpb.SearchResults, error) {
	handles := make([]qnview.SealedSegmentHandle, len(in))
	for i, item := range in {
		handles[i] = item.Handle
	}
	first := in[0]
	reads := pinnedSealedReads(handles, first.MVCC.GetTransformingTimetick(), true)
	req := &querypb.SearchRequest{Req: first.Request, FilterOnly: first.Options.GetFilterOnly(), EnableExprCache: first.Options.GetEnableExprCache()}
	return viewquerytest.Search(ctx, f.scheduler, reads, req, first.MVCC)
}

func (f sealedStageFixture) Query(ctx context.Context, in []sealedQueryInput) (*internalpb.RetrieveResults, error) {
	handles := make([]qnview.SealedSegmentHandle, len(in))
	for i, item := range in {
		handles[i] = item.Handle
	}
	first := in[0]
	reads := pinnedSealedReads(handles, first.MVCC.GetTransformingTimetick(), false)
	return viewquerytest.Query(ctx, f.scheduler, reads, &querypb.QueryRequest{Req: first.Request}, first.MVCC)
}
