package snview

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/segmentscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestStatisticsGrowingHandlesUseSelectedDataVersion(t *testing.T) {
	paramtable.Init()
	initcore.InitLocalChunkManager(t.TempDir())
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{
		CollectionID: 1, Schema: &schemapb.CollectionSchema{Name: "statistics", Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		}},
	})
	require.NoError(t, err)
	defer collection.Release()
	segment, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: collection, SegmentID: 1000, SegmentType: segcore.SegmentTypeGrowing})
	require.NoError(t, err)
	defer segment.Release()
	mockey.PatchConvey("retained growing handles and frontier belong to the chosen View", t, func() {
		handle := &mockGrowingSegmentHandle{id: 1000, partitionID: 10}
		runtime := &mockQueryRuntime{handles: []GrowingSegmentHandle{handle}}
		version := qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 8}, QueryVersion: 9}
		released := 0
		lease := &QueryViewLease{Meta: &viewpb.QueryViewMeta{LoadInfoVersion: 12}, Release: func() { released++ }}
		mockey.Mock((*SNQueryViewHandler).acquireUpView).Return(lease, nil).Build()
		mockey.Mock((*SNQueryViewHandler).queryRuntime).Return(runtime, nil).Build()
		mockey.Mock((*mockQueryRuntime).ResolvePartitions).To(func(_ *mockQueryRuntime, load uint64, partitions []int64) ([]int64, error) {
			require.EqualValues(t, 12, load)
			require.Equal(t, []int64{10}, partitions)
			return partitions, nil
		}).Build()
		mockey.Mock((*mockGrowingSegmentHandle).Segment).Return(segment).Build()
		mockey.Mock(mockey.GetMethod(segment, "RowNum")).To(func() int64 {
			require.Zero(t, released)
			require.Zero(t, handle.releaseCount)
			return 7
		}).Build()
		h := &SNQueryViewHandler{}
		req := &viewpb.StatisticsOnViewRequest{ShardId: &viewpb.ShardID{Vchannel: "p_1v0", ReplicaId: 3}, Version: version.IntoProto(), Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90}, PartitionIds: []int64{10}}
		rows, err := h.Statistics(t.Context(), req)
		require.NoError(t, err)
		require.EqualValues(t, 7, rows)
		require.Equal(t, version.DataVersion, runtime.dataVersion)
		require.EqualValues(t, 100, runtime.growingTimetick)
		require.EqualValues(t, 90, runtime.transformingTimetick)
		require.Equal(t, 1, handle.releaseCount)
		require.Equal(t, 1, released)

		runtime.waitErr = context.DeadlineExceeded
		_, err = h.Statistics(t.Context(), req)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 1, handle.releaseCount)
		require.Equal(t, 2, released)
	})
}

func TestPinnedGrowingSegmentsReleaseOnFailure(t *testing.T) {
	mockey.PatchConvey("release only resources acquired for the requested scope", t, func() {
		released := 0
		lease := &QueryViewLease{Meta: &viewpb.QueryViewMeta{}, Release: func() { released++ }}
		acquire := mockey.Mock((*SNQueryViewHandler).acquireUpView).Return(lease, nil).Build()
		handler := &SNQueryViewHandler{}
		pin := func(scope viewquery.ReadScope) (*segmentscheduler.PinnedSegments, error) {
			opened, err := handler.OpenScope(t.Context(), scope)
			if err != nil {
				return nil, err
			}
			defer opened.Release()
			return opened.Pin(t.Context(), nil)
		}
		scope := viewquery.ReadScope{SkipGrowing: true}
		reads, err := pin(scope)
		require.NoError(t, err)
		require.Empty(t, reads.Segments)
		reads.Release()
		require.Zero(t, acquire.Times())

		version := int32(1)
		scope = viewquery.ReadScope{SchemaVersion: &version}
		_, err = pin(scope)
		require.True(t, viewerror.AsViewError(err).IsViewInvalidated())
		require.Equal(t, 1, released)

		scope.SchemaVersion = nil
		runtime := &mockQueryRuntime{}
		getRuntime := mockey.Mock((*SNQueryViewHandler).queryRuntime).Return(nil, context.Canceled).Build()
		_, err = pin(scope)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 2, released)
		getRuntime.Return(runtime, nil)

		resolve := mockey.Mock((*mockQueryRuntime).ResolvePartitions).Return(nil, context.DeadlineExceeded).Build()
		_, err = pin(scope)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 3, released)
		resolve.Return([]int64{10}, nil)

		runtime.handleErr = context.Canceled
		_, err = pin(scope)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 4, released)
	})
}
