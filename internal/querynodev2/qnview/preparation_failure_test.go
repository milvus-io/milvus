package qnview

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestUnsupportedPrepareAfterSuccessfulReservation(t *testing.T) {
	mockey.PatchConvey("actual prepare failure reports its segment once and retains prepared siblings", t, func() {
		f := setupResourceTest(t, nil)
		f.manager.estimator = &resourceTestEstimator{}
		var reservations, attempts, siblingReleases atomic.Int32
		f.releaseMock.UnPatch()
		mockey.Mock((*fakeTransformSegment).Release).To(func(segment *fakeTransformSegment, _ context.Context) error {
			if segment.id == 1000 {
				siblingReleases.Add(1)
			}
			return nil
		}).Build()
		mockey.Mock((*resourceTestEstimator).Reserve).To(func(_ *resourceTestEstimator, _ context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (ResourceReservation, bool, error) {
			if info.SegmentID == 1001 {
				reservations.Add(1)
			}
			return &resourceTestReservation{}, false, nil
		}).Build()
		mockey.Mock((*resourceTestReservation).Release).Return().Build()
		h := NewQNQueryViewHandler(f.manager)
		defer func() {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_ = h.Close(ctx)
			require.NoError(t, h.Close(context.Background()))
		}()
		reports := make(chan *viewpb.QueryViewOfShard, 16)
		siblingReady := make(chan struct{})
		var siblingReported atomic.Bool
		apply := func(req AcquireSegments) {
			h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtQueryNode(req.Meta, req.View), OnReport: func(report qviews.QueryViewAtWorkNode) {
				pb := proto.Clone(report.IntoProto()).(*viewpb.QueryViewOfShard)
				if pb.Meta.Version.QueryVersion == 2 {
					for _, id := range pb.QueryNode[0].Partitions[0].ReadySegmentIds {
						if id == 1000 && !siblingReported.Swap(true) {
							close(siblingReady)
						}
					}
				}
				reports <- pb
			}}})
		}
		await := func(state viewpb.QueryViewState) *viewpb.QueryViewOfShard {
			t.Helper()
			timer := time.NewTimer(3 * time.Second)
			defer timer.Stop()
			for {
				select {
				case report := <-reports:
					if report.Meta.State == state {
						return report
					}
				case <-timer.C:
					t.Fatal("missing QN state report", state)
					return nil
				}
			}
		}
		apply(f.request(1, 1, 1))
		await(viewpb.QueryViewState_QueryViewStateReady)
		f.prepareMock.UnPatch()
		mockey.Mock((*resourceTestLoader).PrepareReadState).To(func(_ *resourceTestLoader, ctx context.Context, _ TransformSegment, _ segments.ReadState, _ CollectionRuntime, snapshot SegmentLoadInfoSnapshot) (segments.ReadState, error) {
			if snapshot.LoadInfo.SegmentID == 1001 {
				attempts.Add(1)
				select {
				case <-siblingReady:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return nil, merr.Wrap(merr.ErrSegcoreUnsupported, "unsupported sealed format")
			}
			return &resourceTestRead{}, nil
		}).Build()
		req := f.request(2, 1, 1)
		req.View.Partitions[0].SegmentIds = []int64{1000, 1001}
		req.View.Partitions[0].SegmentManifestVersions = []int64{1, 1}
		apply(req)
		report := await(viewpb.QueryViewState_QueryViewStateUnrecoverable)
		require.Len(t, report.QueryNode[0].FailedSegments, 1)
		require.EqualValues(t, 1001, report.QueryNode[0].FailedSegments[0].SegmentId)
		require.Equal(t, viewpb.SegmentPerparingFailure_UnsupportedCapability, report.QueryNode[0].FailedSegments[0].Reason)
		require.Contains(t, report.QueryNode[0].Partitions[0].ReadySegmentIds, int64(1000))
		require.EqualValues(t, 1, reservations.Load())
		old := f.request(1, 1, 1)
		old.Meta.State = viewpb.QueryViewState_QueryViewStateDropped
		apply(old)
		await(viewpb.QueryViewState_QueryViewStateDropped)
		require.Zero(t, siblingReleases.Load(), "the failed view itself retains its prepared sibling")
		require.EqualValues(t, 1, attempts.Load())
		// Replaying the placement must report the failure without another load.
		apply(req)
		await(viewpb.QueryViewState_QueryViewStateUnrecoverable)
		require.EqualValues(t, 1, attempts.Load())
		require.EqualValues(t, 1, reservations.Load())
	})
}

func TestQNPreparationFailureReportRetainsExactCause(t *testing.T) {
	for _, lateReady := range []bool{false, true} {
		t.Run(map[bool]string{false: "already-ready", true: "delayed-ready"}[lateReady], func(t *testing.T) {
			sm := NewQNQueryViewStateMachine(buildTestMeta(), buildTestQNView())
			if !lateReady {
				sm.OnSegmentsReady(map[int64][]int64{10: {1001}})
			}
			failure := &viewpb.SegmentPerparingFailure{SegmentId: 1000, Reason: viewpb.SegmentPerparingFailure_DiskLimitExceeded}
			sm.OnUnrecoverable(failure)
			failure.SegmentId = 9999
			if lateReady {
				sm.OnSegmentsReady(map[int64][]int64{10: {1001}})
			}
			first := sm.ConsumeReport()
			require.Equal(t, viewpb.QueryViewState_QueryViewStateUnrecoverable, first.Meta.State)
			require.Len(t, first.QueryNode[0].FailedSegments, 1)
			require.EqualValues(t, 1000, first.QueryNode[0].FailedSegments[0].SegmentId)
			require.Equal(t, viewpb.SegmentPerparingFailure_DiskLimitExceeded, first.QueryNode[0].FailedSegments[0].Reason)
			// Reconnect repeats the original failure, independent of callers or
			// consumers mutating their own protobuf copies.
			first.QueryNode[0].FailedSegments[0].SegmentId = 9998
			sm.OnCoordStateDelivered(qviews.QueryViewStatePreparing)
			repeated := sm.ConsumeReport()
			require.EqualValues(t, 1000, repeated.QueryNode[0].FailedSegments[0].SegmentId)
			require.Equal(t, !lateReady, len(repeated.QueryNode[0].Partitions[0].ReadySegmentIds) > 0)
		})
	}
}

func TestCapacityFailureReportExcludesCatchupSibling(t *testing.T) {
	mockey.PatchConvey("released admission is not readiness and does not blame a catching-up sibling", t, func() {
		f := setupResourceTest(t, nil)
		f.manager.estimator = &resourceTestEstimator{}
		catchup := newFakeTransformRegistration()
		f.registerMock.UnPatch()
		mockey.Mock((*fakeTransformLogBuffer).RegisterSegment).Return(catchup, nil).Build()
		var released atomic.Bool
		mockey.Mock((*resourceTestReservation).Release).To(func(*resourceTestReservation) { released.Store(true) }).Build()
		mockey.Mock((*resourceTestEstimator).Reserve).To(func(_ *resourceTestEstimator, _ context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (ResourceReservation, bool, error) {
			if info.SegmentID == 1001 {
				return &resourceTestReservation{}, false, nil
			}
			return nil, !released.Load(), merr.ErrServiceMemoryLimitExceeded
		}).Build()
		h := NewQNQueryViewHandler(f.manager)
		req := f.request(1, 1, 1)
		req.View.Partitions[0].SegmentIds = []int64{1000, 1001}
		req.View.Partitions[0].SegmentManifestVersions = []int64{1, 1}
		view := qviews.NewQueryViewAtQueryNode(req.Meta, req.View)
		reports := make(chan *viewpb.QueryViewOfShard, 8)
		h.ApplyViews([]handler.ApplyView{{View: view, OnReport: func(report qviews.QueryViewAtWorkNode) {
			reports <- proto.Clone(report.IntoProto()).(*viewpb.QueryViewOfShard)
		}}})
		defer func() {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_ = h.Close(ctx)
			require.NoError(t, h.Close(context.Background()))
		}()
		select {
		case report := <-reports:
			require.True(t, released.Load())
			require.Equal(t, viewpb.QueryViewState_QueryViewStateUnrecoverable, report.Meta.State)
			require.Empty(t, report.QueryNode[0].Partitions[0].ReadySegmentIds)
			require.Len(t, report.QueryNode[0].FailedSegments, 1)
			require.EqualValues(t, 1000, report.QueryNode[0].FailedSegments[0].SegmentId)
			require.Equal(t, viewpb.SegmentPerparingFailure_MemoryLimitExceeded, report.QueryNode[0].FailedSegments[0].Reason)
			require.EqualValues(t, 1, f.loads.Load(), "only the unfailed sibling physically loaded")
		case <-time.After(15 * time.Second):
			t.Fatal("capacity failure did not reach the QN report")
		}
	})
}
