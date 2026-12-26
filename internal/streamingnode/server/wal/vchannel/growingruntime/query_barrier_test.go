package growingruntime

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
)

func TestQueryBarrierAdvancesBothFrontiers(t *testing.T) {
	r := newRuntime()
	r.markGrowingTimeTick(90)
	r.markTransformTimeTick(10)
	event := walview.VChannelResourceEvent{QueryBarrier: &walview.QueryBarrierEvent{TimeTick: 100}}
	require.NoError(t, r.ApplyLiveEvent(t.Context(), event))
	require.NoError(t, r.WaitMVCCVisible(t.Context(), 100, 100))
	event.QueryBarrier.TimeTick = 80
	require.NoError(t, r.ApplyLiveEvent(t.Context(), event))
	require.EqualValues(t, 100, r.AppliedGrowingTimeTick())
	require.EqualValues(t, 100, r.AppliedTransformTimeTick())
	// Partition refresh must replay a barrier that arrived after its snapshot.
	refresh := &partitionRefresh{timeTick: 50}
	require.True(t, refresh.includes(event))
	refresh.timeTick = 100
	require.False(t, refresh.includes(event))
}

func TestSplitSourceWatermarkIsolationAndRelease(t *testing.T) {
	ctx := t.Context()
	r := newRuntime()
	defer r.Close()
	// Target PChannel is already at TimeTick 500; P_source messages at 20..35 must still apply
	// without advancing P_target's watermarks, and P_source messages at 900 must not inflate P_target.
	r.markTimeTicks(500, 500)

	id := rmq.NewRmqID(1)
	flush := message.NewFlushMessageBuilderV2().
		WithVChannel("p0_1v0").
		WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 2, SegmentId: 101}).
		WithBody(&message.FlushMessageBody{}).
		MustBuildMutable().WithLastConfirmed(id).WithTimeTick(35).IntoImmutableMessage(id)

	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: flush, FromSplitSource: true}))
	require.True(t, r.SegmentFlushed(101))
	require.EqualValues(t, 500, r.AppliedGrowingTimeTick())
	require.EqualValues(t, 35, r.splitSourceGrowingTimeTick.Load())

	del := message.NewDeleteMessageBuilderV1().
		WithVChannel("p0_1v0").
		WithHeader(&message.DeleteMessageHeader{CollectionId: 1}).
		WithBody(&message.DeleteRequest{
			PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
			Timestamps:  []uint64{900},
			NumRows:     1,
		}).
		MustBuildMutable().WithLastConfirmed(id).WithTimeTick(900).IntoImmutableMessage(id)
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: del, FromSplitSource: true}))
	require.EqualValues(t, 500, r.AppliedGrowingTimeTick(), "P_source event must not inflate P_target MVCC watermark")
	require.EqualValues(t, 500, r.AppliedTransformTimeTick(), "P_source delete must not inflate P_target transform watermark")
	require.EqualValues(t, 900, r.splitSourceTransformTimeTick.Load())

	// Non-advancing split-source barrier is a no-op.
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: 35},
		FromSplitSource: true,
	}))
	require.EqualValues(t, 900, r.splitSourceGrowingTimeTick.Load())

	// Partition refresh includes FromSplitSource events regardless of P_target snapshot timeTick.
	refresh := &partitionRefresh{timeTick: 1000}
	require.True(t, refresh.includes(walview.VChannelResourceEvent{Message: flush, FromSplitSource: true}))
	require.True(t, refresh.includes(walview.VChannelResourceEvent{QueryBarrier: &walview.QueryBarrierEvent{TimeTick: 40}, FromSplitSource: true}))

	// Sealed split-source segment waits for splitSourceGrowingTimeTick > flushTimeTick, not P_target's watermark.
	r2 := newRuntime()
	defer r2.Close()
	r2.markTimeTicks(500, 500)
	require.NoError(t, r2.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: flush, FromSplitSource: true}))
	dv := qviews.DataVersion{StreamingVersion: 3}
	require.NoError(t, r2.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 101, VChannel: "p1_1v1", SealedAtDataVersion: dv},
	}))
	r2.Truncate(dv)
	require.Equal(t, []int64{101}, r2.SegmentIDs(), "must wait until splitSourceGrowingTimeTick > 35")
	require.NoError(t, r2.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: 36},
		FromSplitSource: true,
	}))
	require.Empty(t, r2.SegmentIDs(), "split-source barrier > 35 releases sealed segment")
}
