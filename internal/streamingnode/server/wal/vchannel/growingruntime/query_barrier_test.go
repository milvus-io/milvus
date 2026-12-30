package growingruntime

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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
	r.markSegmentSealedWithMeta(999, dv51, 0, false)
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
	r.markSegmentSealedWithMeta(1000, dv52, 0, false)
	require.Empty(t, r.pendingSeals)
}

func TestNewC1PreparePartitionsWaitsForSplitSourceVisibleAndSetsReplaySkipThrough(t *testing.T) {
	initSegcoreForRuntimeTest(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Verify WaitSplitSourceVisible edge cases (nil runtime, canceled ctx, closed runtime).
	var nilRuntime *Runtime
	require.ErrorIs(t, nilRuntime.WaitSplitSourceVisible(ctx, 10), merr.ErrServiceInternal)
	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	tmp := newRuntime()
	require.ErrorIs(t, tmp.WaitSplitSourceVisible(canceledCtx, 10), context.Canceled)
	tmp.Close()
	require.True(t, viewerror.AsViewError(tmp.WaitSplitSourceVisible(ctx, 10)).IsViewInvalidated())

	schema := &schemapb.CollectionSchema{
		Name: "split_partition_refresh", Version: 1,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 0, Name: "RowID", DataType: schemapb.DataType_Int64},
			{FieldID: 1, Name: "Timestamp", DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
	mkInsert := func(segID, partID, pk int64, ts uint64) message.ImmutableMessage {
		field := &schemapb.FieldData{
			FieldId: 100, Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{pk}}}}},
		}
		return message.NewInsertMessageBuilderV1().
			WithVChannel("p0_1v0").
			WithHeader(&message.InsertMessageHeader{
				CollectionId: 1,
				Partitions: []*messagespb.PartitionSegmentAssignment{{
					PartitionId:       partID,
					Rows:              1,
					SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: segID},
				}},
			}).
			WithBody(&msgpb.InsertRequest{
				CollectionID: 1, PartitionID: partID, SegmentID: segID,
				Version: msgpb.InsertDataVersion_ColumnBased, NumRows: 1,
				RowIDs: []int64{pk}, Timestamps: []uint64{ts}, FieldsData: []*schemapb.FieldData{field},
			}).
			MustBuildMutable().WithTimeTick(ts).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(int64(ts)))
	}

	// Snapshot for newly loaded partition 20 has BaseGrowingTimeTick=100, BaseSplitSourceTimeTick=45,
	// and FromSplitSource segment 501 with CheckpointTimeTick=25 plus snapshot inserts at ts=20 (skipped) and ts=40 (applied!).
	snapshot := walview.VChannelWALView{
		CollectionID:            1,
		VChannel:                "p1_1v1",
		Schema:                  schema,
		WriteSchema:             schema,
		BaseGrowingTimeTick:     100,
		BaseSplitSourceTimeTick: 45,
		SegmentSnapshot: walview.VisibleSegmentSnapshot{
			DataVersion: qviews.DataVersion{StreamingVersion: 1},
			Segments: []walview.VisibleSegment{{
				SegmentID:       501,
				PartitionID:     20,
				Schema:          schema,
				FromSplitSource: true,
				Assignment: &streamingpb.SegmentAssignmentMeta{
					SegmentId:          501,
					PartitionId:        20,
					CheckpointTimeTick: 25,
				},
				Data: walview.SegmentSnapshotData{
					InsertMessages: []message.ImmutableMessage{
						mkInsert(501, 20, 200, 20), // <= CheckpointTimeTick(25): skipped
						mkInsert(501, 20, 400, 40), // in (25, 45]: MUST be loaded before raising replaySkipThrough to 45
					},
				},
			}},
		},
	}

	captured := make(chan struct{})
	r := newRuntime()
	defer r.Close()
	require.NoError(t, r.Prepare(ctx, walview.VChannelWALView{
		CollectionID:            1,
		VChannel:                "p1_1v1",
		Schema:                  schema,
		WriteSchema:             schema,
		PartitionIDs:            []int64{10},
		BaseGrowingTimeTick:     100,
		BaseSplitSourceTimeTick: 30, // QueryRuntime.pending still has FromSplitSource events (30, 45] undrained!
		CaptureQueryView: func(_ *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) bool {
			install(snapshot)
			close(captured)
			return true
		},
	}))

	done := make(chan error, 1)
	go func() {
		done <- r.PreparePartitions(ctx, &viewpb.QueryViewMeta{}, []int64{20})
	}()
	<-captured

	// Even though BaseGrowingTimeTick(100) is already visible, PreparePartitions MUST wait for splitSourceGrowingWatermark >= 45.
	require.Never(t, func() bool { return len(done) > 0 }, 30*time.Millisecond, 5*time.Millisecond)
	require.False(t, r.partitionLoaded(20))

	// Drain pre-snapshot FromSplitSource event at ts=40 (ignored by r while partition 20 is not merged yet)
	// plus post-snapshot FromSplitSource insert at ts=50 (buffered in stage.pending) and barrier at 45!
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkInsert(501, 20, 400, 40), FromSplitSource: true}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: 45},
		FromSplitSource: true,
	}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkInsert(501, 20, 500, 50), FromSplitSource: true}))

	require.NoError(t, <-done)
	require.True(t, r.partitionLoaded(20))
	seg501 := r.segments[501]
	require.NotNil(t, seg501)
	require.EqualValues(t, 45, seg501.replaySkipThrough, "replaySkipThrough must be raised to BaseSplitSourceTimeTick after loading snapshot inserts")

	cseg, ok := r.Segment(501)
	require.True(t, ok)
	require.EqualValues(t, 2, cseg.RowNum(), "snapshot insert at ts=40 and post-snapshot insert at ts=50 must each apply once")

	// A duplicate live insert replay at ts <= 45 is idempotently skipped by replaySkipThrough == 45.
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkInsert(501, 20, 450, 45), FromSplitSource: true}))
	require.EqualValues(t, 2, cseg.RowNum())

	// Post-drain recapture (BaseSplitSourceTimeTick == math.MaxUint64 - 1) does not block on WaitSplitSourceVisible.
	rPost := newRuntime()
	defer rPost.Close()
	require.NoError(t, rPost.Prepare(ctx, walview.VChannelWALView{
		CollectionID:        1,
		VChannel:            "p1_1v1",
		Schema:              schema,
		WriteSchema:         schema,
		PartitionIDs:        []int64{10},
		BaseGrowingTimeTick: 100,
		CaptureQueryView: func(_ *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) bool {
			install(walview.VChannelWALView{
				BaseGrowingTimeTick:     100,
				BaseSplitSourceTimeTick: math.MaxUint64 - 1,
			})
			return true
		},
	}))
	require.NoError(t, rPost.PreparePartitions(ctx, &viewpb.QueryViewMeta{}, []int64{30}))
	require.True(t, rPost.partitionLoaded(30))

	// Cancellation while waiting on WaitSplitSourceVisible aborts PreparePartitions without publishing the scope.
	waitCap := make(chan struct{})
	rCancel := newRuntime()
	defer rCancel.Close()
	require.NoError(t, rCancel.Prepare(ctx, walview.VChannelWALView{
		CollectionID:        1,
		VChannel:            "p1_1v1",
		Schema:              schema,
		WriteSchema:         schema,
		PartitionIDs:        []int64{10},
		BaseGrowingTimeTick: 100,
		CaptureQueryView: func(_ *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) bool {
			install(walview.VChannelWALView{
				BaseGrowingTimeTick:     100,
				BaseSplitSourceTimeTick: 60,
			})
			close(waitCap)
			return true
		},
	}))
	waitCtx, cancelWait := context.WithCancel(ctx)
	waitDone := make(chan error, 1)
	go func() { waitDone <- rCancel.PreparePartitions(waitCtx, &viewpb.QueryViewMeta{}, []int64{40}) }()
	<-waitCap
	require.Eventually(t, func() bool { return rCancel.splitSourceGrowingWatermark.WaiterCount() == 1 }, time.Second, time.Millisecond)
	cancelWait()
	require.ErrorIs(t, <-waitDone, context.Canceled)
	require.False(t, rCancel.partitionLoaded(40))
}

func TestNewC2PrewarmOutOfOrderSegmentSealedBeforeSplitSourceReplay(t *testing.T) {
	initSegcoreForRuntimeTest(t)
	ctx := t.Context()
	schema := &schemapb.CollectionSchema{
		Name: "prewarm_early_seal", Version: 1,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 0, Name: "RowID", DataType: schemapb.DataType_Int64},
			{FieldID: 1, Name: "Timestamp", DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}

	r := newRuntime()
	defer r.Close()
	require.NoError(t, r.Prepare(ctx, walview.VChannelWALView{
		CollectionID:        1,
		VChannel:            "p1_1v1",
		Schema:              schema,
		WriteSchema:         schema,
		PartitionIDs:        []int64{10},
		BaseGrowingTimeTick: 200,
	}))

	dv2 := qviews.DataVersion{StreamingVersion: 2, CompactVersion: 1}
	dv3 := qviews.DataVersion{StreamingVersion: 2, CompactVersion: 2}

	// Subcase A: Early SegmentSealedEvent arrives BEFORE CreateSegment/Insert/Flush for 505,
	// including tightening from dv3(flush=75) -> dv2(flush=80).
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{
			SegmentID:           505,
			VChannel:            "p1_1v1",
			SealedAtDataVersion: dv3,
			FlushTimeTick:       75,
			FromSplitSource:     true,
		},
		FromSplitSource: true,
	}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{
			SegmentID:           505,
			VChannel:            "p1_1v1",
			SealedAtDataVersion: dv2,
			FlushTimeTick:       80,
			FromSplitSource:     true,
		},
		FromSplitSource: true,
	}))
	r.Truncate(dv2)
	require.Contains(t, r.pendingSeals, int64(505))
	require.Equal(t, dv2, r.pendingSeals[505].sealedAt)
	require.EqualValues(t, 80, r.pendingSeals[505].flushTimeTick)

	id := rmq.NewRmqID(1)
	mkCreate := func(segID int64, ts uint64) message.ImmutableMessage {
		return message.NewCreateSegmentMessageBuilderV2().
			WithVChannel("p0_1v0").
			WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: segID}).
			WithBody(&message.CreateSegmentMessageBody{}).
			MustBuildMutable().WithTimeTick(ts).WithLastConfirmed(id).IntoImmutableMessage(id)
	}
	mkInsert := func(segID, pk int64, ts uint64) message.ImmutableMessage {
		field := &schemapb.FieldData{
			FieldId: 100, Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{pk}}}}},
		}
		return message.NewInsertMessageBuilderV1().
			WithVChannel("p0_1v0").
			WithHeader(&message.InsertMessageHeader{
				CollectionId: 1,
				Partitions: []*messagespb.PartitionSegmentAssignment{{
					PartitionId:       10,
					Rows:              1,
					SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: segID},
				}},
			}).
			WithBody(&msgpb.InsertRequest{
				CollectionID: 1, PartitionID: 10, SegmentID: segID,
				Version: msgpb.InsertDataVersion_ColumnBased, NumRows: 1,
				RowIDs: []int64{pk}, Timestamps: []uint64{ts}, FieldsData: []*schemapb.FieldData{field},
			}).
			MustBuildMutable().WithTimeTick(ts).WithLastConfirmed(id).IntoImmutableMessage(id)
	}
	mkFlush := func(segID int64, ts uint64) message.ImmutableMessage {
		return message.NewFlushMessageBuilderV2().
			WithVChannel("p0_1v0").
			WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: segID}).
			WithBody(&message.FlushMessageBody{}).
			MustBuildMutable().WithTimeTick(ts).WithLastConfirmed(id).IntoImmutableMessage(id)
	}

	// Late follower replay of CreateSegment(60) -> Insert(70) -> Flush(80) MUST NOT error or panic!
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkCreate(505, 60), FromSplitSource: true}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkInsert(505, 1, 70), FromSplitSource: true}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkFlush(505, 80), FromSplitSource: true}))
	require.Contains(t, r.SegmentIDs(), int64(505), "must remain retained until splitSourceGrowingTimeTick > 80")

	// Subcase B: CreateSegment(506, ts=82) arrives FIRST, then early SegmentSealedEvent(506, FlushTimeTick=90),
	// AND Subcase C: SegmentSealedEvent(507, FlushTimeTick=0, FromSplitSource=true) before CreateSegment(507, ts=84) + Insert(507, ts=85).
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkCreate(506, 82), FromSplitSource: true}))
	require.NotContains(t, r.SegmentIDs(), int64(505), "ts=82 > 80 automatically released 505")
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{
			SegmentID:           506,
			VChannel:            "p1_1v1",
			SealedAtDataVersion: dv3,
			FlushTimeTick:       90,
			FromSplitSource:     true,
		},
		FromSplitSource: true,
	}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{
			SegmentID:           507,
			VChannel:            "p1_1v1",
			SealedAtDataVersion: dv3,
			FlushTimeTick:       0,
			FromSplitSource:     true,
		},
		FromSplitSource: true,
	}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkCreate(507, 84), FromSplitSource: true}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkInsert(507, 2, 85), FromSplitSource: true}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkInsert(506, 3, 88), FromSplitSource: true}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkFlush(506, 90), FromSplitSource: true}))

	// Subcase D: attachSegmentLocked consuming a pendingSeal with fromSplitSource=true, flushTimeTick=95.
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{
			SegmentID:           508,
			VChannel:            "p1_1v1",
			SealedAtDataVersion: dv3,
			FlushTimeTick:       95,
			FromSplitSource:     true,
		},
	}))
	attached508 := newGrowingSegment(nil, 508, 10)
	require.True(t, r.addSegment(attached508))
	require.True(t, attached508.isFromSplitSource())
	require.True(t, attached508.isFlushed())
	require.EqualValues(t, 95, attached508.flushTimeTick)

	r.Truncate(dv3)
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: 96},
		FromSplitSource: true,
	}))
	require.Empty(t, r.SegmentIDs())
}
