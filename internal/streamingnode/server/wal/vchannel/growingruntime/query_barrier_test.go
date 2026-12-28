package growingruntime

import (
	"context"
	"math"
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

func TestSplitSourceDrainedTighteningPendingSealsPruningAndBaseTimeTick(t *testing.T) {
	ctx := t.Context()
	r := newRuntime()
	defer r.Close()

	// Prepare wires BaseSplitSourceTimeTick & SyncSplitSource into splitSourceGrowingTimeTick & splitSourceTransformTimeTick.
	require.NoError(t, r.Prepare(ctx, walview.VChannelWALView{
		PartitionIDs:            []int64{10},
		BaseGrowingTimeTick:     100,
		BaseSplitSourceTimeTick: 45,
		SyncSplitSource:         func(context.Context, qviews.DataVersion, func(walview.VChannelResourceEvent) bool) error { return nil },
	}))
	require.EqualValues(t, 45, r.splitSourceGrowingTimeTick.Load())
	require.EqualValues(t, 45, r.splitSourceTransformTimeTick.Load())

	// Create 3 split-source segments and 1 local target segment.
	segExact := newGrowingSegment(nil, 201, 10)
	segExact.segment = fakeCSegment{id: 201}
	segExact.markFromSplitSource()
	segExact.markFlushed(30)
	segExact.markSealed(qviews.DataVersion{StreamingVersion: 5, CompactVersion: 1})
	require.True(t, r.addSegment(segExact))

	segUnsealed := newGrowingSegment(nil, 202, 10)
	segUnsealed.segment = fakeCSegment{id: 202}
	segUnsealed.markFromSplitSource()
	require.True(t, r.addSegment(segUnsealed))

	segLateExact := newGrowingSegment(nil, 203, 10)
	segLateExact.segment = fakeCSegment{id: 203}
	segLateExact.markFromSplitSource()
	require.True(t, r.addSegment(segLateExact))

	segLocal := newGrowingSegment(nil, 301, 10)
	segLocal.segment = fakeCSegment{id: 301}
	require.True(t, r.addSegment(segLocal))

	// Early seal for unloaded partition segment 999 buffers into r.pendingSeals;
	// before SplitSourceDrained, Truncate must retain pendingSeals[999].
	dv51 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 1}
	dv52 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 2}
	dv53 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 3}
	r.markSegmentSealed(999, dv51)
	require.Contains(t, r.pendingSeals, int64(999))
	r.Truncate(dv51)
	require.Contains(t, r.pendingSeals, int64(999), "must wait for split-source drain watermark before pruning pendingSeals")

	// Partition refresh filters FromSplitSource messages/barriers by splitSourceTimeTick and always includes SplitSourceDrained.
	refresh := &partitionRefresh{timeTick: 100, splitSourceTimeTick: 45, version: dv51}
	id := rmq.NewRmqID(1)
	msg45 := message.NewFlushMessageBuilderV2().WithVChannel("p0_1v0").
		WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 202}).
		WithBody(&message.FlushMessageBody{}).MustBuildMutable().WithLastConfirmed(id).WithTimeTick(45).IntoImmutableMessage(id)
	msg46 := message.NewFlushMessageBuilderV2().WithVChannel("p0_1v0").
		WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 202}).
		WithBody(&message.FlushMessageBody{}).MustBuildMutable().WithLastConfirmed(id).WithTimeTick(46).IntoImmutableMessage(id)
	require.False(t, refresh.includes(walview.VChannelResourceEvent{Message: msg45, FromSplitSource: true}))
	require.True(t, refresh.includes(walview.VChannelResourceEvent{Message: msg46, FromSplitSource: true}))
	require.False(t, refresh.includes(walview.VChannelResourceEvent{QueryBarrier: &walview.QueryBarrierEvent{TimeTick: 45}, FromSplitSource: true}))
	require.True(t, refresh.includes(walview.VChannelResourceEvent{QueryBarrier: &walview.QueryBarrierEvent{TimeTick: 46}, FromSplitSource: true}))
	require.True(t, refresh.includes(walview.VChannelResourceEvent{SplitSourceDrained: &walview.SplitSourceDrainedEvent{DataVersion: dv52}, FromSplitSource: true}))

	// Apply SplitSourceDrained at dv53 first: advances watermarks to MaxUint64-1, drain-seals 202 & 203 at dv53,
	// preserves exact catalog seal dv51 on 201 (releasing 201 since truncateDataVersion == dv51), and prunes pendingSeals[999].
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SplitSourceDrained: &walview.SplitSourceDrainedEvent{DataVersion: dv53},
		FromSplitSource:    true,
	}))
	require.Equal(t, uint64(math.MaxUint64-1), r.splitSourceGrowingTimeTick.Load())
	require.Equal(t, uint64(math.MaxUint64-1), r.splitSourceTransformTimeTick.Load())
	require.NotContains(t, r.pendingSeals, int64(999), "pendingSeals <= truncateDataVersion must be pruned once watermarks pass")
	require.NotContains(t, r.SegmentIDs(), int64(201), "201 preserved smaller exact seal dv51 and released at Truncate(dv51)")
	require.Equal(t, dv53, segUnsealed.sealedAtDataVersion)
	require.True(t, segUnsealed.isFlushed())
	require.False(t, segLocal.hasSealedAtDataVersion, "local segment 301 must not be sealed by SplitSourceDrained")

	// Out-of-order earlier post-drain SplitSourceDrained at dv52 tightens 202 & 203 down to dv52 without panicking.
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SplitSourceDrained: &walview.SplitSourceDrainedEvent{DataVersion: dv52},
		FromSplitSource:    true,
	}))
	require.Equal(t, dv52, segUnsealed.sealedAtDataVersion)

	// A late SegmentSealed at higher dv53 on drain-sealed 202 does NOT widen its tightened dv52 drain bound.
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 202, SealedAtDataVersion: dv53},
	}))
	require.Equal(t, dv52, segUnsealed.sealedAtDataVersion)

	// Any split-source segment attached after SplitSourceDrained inherits the tightened drain bound dv52 immediately.
	segLateAttach := newGrowingSegment(nil, 204, 10)
	segLateAttach.segment = fakeCSegment{id: 204}
	segLateAttach.markFromSplitSource()
	require.True(t, r.addSegment(segLateAttach))
	require.Equal(t, dv52, segLateAttach.sealedAtDataVersion)

	// Late exact SegmentSealedEvent(dv51) on drain-sealed 203 upgrades to exact dv51 without panicking and releases it.
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 203, SealedAtDataVersion: dv51},
	}))
	require.NotContains(t, r.SegmentIDs(), int64(203))

	// Truncating to dv52 releases 202 & 204 while keeping local 301, and any subsequent <= dv52 seal for an unloaded segment is dropped immediately.
	r.Truncate(dv52)
	require.Equal(t, []int64{301}, r.SegmentIDs())
	r.markSegmentSealed(1000, dv52)
	require.Empty(t, r.pendingSeals)
}
