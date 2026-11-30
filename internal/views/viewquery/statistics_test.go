package viewquery_test

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/views/segmentscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestStatisticsRPCDelegatesAndPreservesErrors(t *testing.T) {
	mockey.PatchConvey("statistics bypasses the scheduler and preserves the View error contract", t, func() {
		req := &viewpb.StatisticsOnViewRequest{
			ShardId:      &viewpb.ShardID{Vchannel: "p_1v0", ReplicaId: 3},
			Version:      &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 8}, QueryVersion: 9},
			Mvcc:         &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90},
			PartitionIds: []int64{10},
		}
		var providerErr error
		provider := mockey.Mock((*snview.SNQueryViewHandler).OpenScope).To(func(_ *snview.SNQueryViewHandler, _ context.Context, got viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
			require.Same(t, req.Mvcc, got.MVCC)
			require.Equal(t, req.PartitionIds, got.PartitionIDs)
			if providerErr != nil {
				return nil, providerErr
			}
			return &viewquery.OpenedReadScope{Release: func() {}, Pin: func(context.Context, *viewpb.SegmentSelection) (*segmentscheduler.PinnedSegments, error) {
				return segmentscheduler.NewPinnedSegments(nil, 0, 100, got.ShardID.VChannel, nil, nil), nil
			}}, nil
		}).Build()
		server := viewquery.NewFramework(&snview.SNQueryViewHandler{}, nil, nil)
		result, err := server.StatisticsOnView(t.Context(), req)
		require.NoError(t, err)
		require.EqualValues(t, 0, result.GetRowCount())
		providerErr = viewerror.NewViewInvalidated("retired")
		_, err = server.StatisticsOnView(t.Context(), req)
		require.Same(t, providerErr, err)
		providerErr = context.Canceled
		_, err = server.StatisticsOnView(t.Context(), req)
		require.ErrorIs(t, err, context.Canceled)
		calls := provider.Times()
		_, err = server.StatisticsOnView(t.Context(), nil)
		require.Error(t, err)
		require.Equal(t, calls, provider.Times())
	})
}
