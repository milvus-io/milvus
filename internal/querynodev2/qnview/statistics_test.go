package qnview

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestStatisticsUsesPinnedReadStateAndPartitionScope(t *testing.T) {
	mockey.PatchConvey("count through the acquired ReadState, not the latest base", t, func() {
		mgr := newMockSegmentManager()
		handle := &mockSealedSegmentHandle{id: 1000, partitionID: 10}
		mgr.queryHandles = []SealedSegmentHandle{handle}
		read := &segments.LocalSegment{}
		mockey.Mock((*mockSealedSegmentHandle).Segment).Return(&viewSchemaSegment{read: read}).Build()
		mockey.Mock((*segments.LocalSegment).RowNum).To(func(s *segments.LocalSegment) int64 {
			require.Same(t, read, s)
			require.True(t, mgr.waitCalled)
			require.Zero(t, handle.releaseCount)
			return 17
		}).Build()
		h := NewQNQueryViewHandler(mgr)
		view := newPreparingQNView(1, 1)
		rc := &reportCollector{}
		h.ApplyViews([]handler.ApplyView{{View: view, OnReport: rc.onReport}})
		acquired, _ := mgr.getAcquired(view.QueryViewKey())
		acquired.OnReady(map[int64][]int64{10: {1000, 1001}, 20: {2000}})
		server := viewquery.NewFramework(h, nil, nil)
		response, err := server.StatisticsOnView(t.Context(), &viewpb.StatisticsOnViewRequest{
			ShardId: view.ShardID().IntoProto(), Version: view.QueryViewKey().QueryViewVersion.IntoProto(),
			Mvcc: &viewpb.QueryPlanMVCC{TransformingTimetick: 99}, PartitionIds: []int64{10},
		})
		require.NoError(t, err)
		require.EqualValues(t, 17, response.GetRowCount())
		require.EqualValues(t, 99, mgr.waitTimetick)
		require.Len(t, mgr.queryView.GetPartitions(), 1)
		require.EqualValues(t, 10, mgr.queryView.GetPartitions()[0].GetPartitionId())
		require.Equal(t, 1, handle.releaseCount)

		ctx, cancel := context.WithCancel(t.Context())
		mgr.beforeQuery = cancel
		_, err = server.StatisticsOnView(ctx, &viewpb.StatisticsOnViewRequest{
			ShardId: view.ShardID().IntoProto(), Version: view.QueryViewKey().QueryViewVersion.IntoProto(),
			Mvcc: &viewpb.QueryPlanMVCC{},
		})
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 2, handle.releaseCount)
		_, err = server.StatisticsOnView(t.Context(), &viewpb.StatisticsOnViewRequest{})
		require.Error(t, err)
		_, err = server.StatisticsOnView(t.Context(), &viewpb.StatisticsOnViewRequest{
			ShardId: view.ShardID().IntoProto(), Version: &viewpb.QueryViewVersion{QueryVersion: 999, DataVersion: &viewpb.DataVersion{}}, Mvcc: &viewpb.QueryPlanMVCC{},
		})
		require.True(t, viewerror.AsViewError(err).IsRetryable())
		// The server interceptor projects the logic error before the client decodes it.
		wireErr := viewerror.NewGRPCStatusFromError(err).Err()
		require.True(t, viewerror.AsViewError(viewerror.ConvertViewError("StatisticsOnView", wireErr)).IsRetryable())
	})
}

func TestPinnedSealedSegmentsReleaseOnFailure(t *testing.T) {
	mockey.PatchConvey("release the view once on every failed acquisition", t, func() {
		released := 0
		lease := &QueryViewLease{Meta: &viewpb.QueryViewMeta{}, View: &viewpb.QueryViewOfQueryNode{}, Release: func() { released++ }}
		mockey.Mock((*QNQueryViewHandler).AcquireReadyView).Return(lease, nil).Build()
		manager := newMockSegmentManager()
		handler := NewQNQueryViewHandler(manager)
		version := int32(1)
		pin := func(scope viewquery.ReadScope) (*sqscheduler.PinnedSegments, error) {
			opened, err := handler.OpenScope(t.Context(), scope)
			if err != nil {
				return nil, err
			}
			defer opened.Release()
			return opened.Pin(t.Context(), nil)
		}
		scope := viewquery.ReadScope{SchemaVersion: &version}
		_, err := pin(scope)
		require.True(t, viewerror.AsViewError(err).IsViewInvalidated())
		require.Equal(t, 1, released)
		require.False(t, manager.waitCalled)

		scope.SchemaVersion = nil
		manager.waitErr = context.DeadlineExceeded
		_, err = pin(scope)
		require.ErrorIs(t, err, manager.waitErr)
		require.Equal(t, 2, released)

		manager.waitErr = nil
		manager.queryErr = context.Canceled
		_, err = pin(scope)
		require.ErrorIs(t, err, manager.queryErr)
		require.Equal(t, 3, released)

		manager.queryErr = nil
		first, second := &mockSealedSegmentHandle{id: 10}, &mockSealedSegmentHandle{id: 20}
		manager.queryHandles = []SealedSegmentHandle{first, second}
		_, err = pin(scope)
		require.ErrorContains(t, err, "segment 10 is not readable")
		require.Equal(t, 1, first.releaseCount)
		require.Equal(t, 1, second.releaseCount)
		require.Equal(t, 4, released)
	})
}
