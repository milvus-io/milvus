package idf

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

func coveredThrough(version int64) walview.VChannelResourceEvent {
	return walview.VChannelResourceEvent{SealedVersionCovered: &walview.SealedVersionCoveredEvent{StreamingVersion: version}}
}

func TestReleaseWaitsForCompactedShardSealsBeforeCapture(t *testing.T) {
	ctx := t.Context()
	module := &StatsManager{provider: NewProvider(nil)}
	defer module.Close()
	initial := qviews.DataVersion{StreamingVersion: 2}
	target := qviews.DataVersion{StreamingVersion: 3, CompactVersion: 1}
	patch := mockey.Mock((*Provider).getSealedBM25Resources).Return(nil, nil).Build()
	defer patch.UnPatch()
	var captures int
	view := walview.VChannelWALView{
		CollectionID: 1, VChannel: "v1", Schema: fieldTestSchema(1, 102),
		SegmentSnapshot:      walview.VisibleSegmentSnapshot{DataVersion: initial},
		SyncShardAssignments: func(context.Context, int64, func(walview.VChannelResourceEvent) bool) error { return nil },
	}
	view.CaptureQueryView = func(meta *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) bool {
		captures++
		snapshot := view
		snapshot.SegmentSnapshot.DataVersion = qviews.FromProtoDataVersion(meta.Version.DataVersion)
		if captures > 1 {
			require.Equal(t, target, snapshot.SegmentSnapshot.DataVersion)
			require.EqualValues(t, 3, meta.RequiredStreamingVersion)
		}
		install(snapshot)
		return true
	}
	first, err := prepareTestView(t, module, view)
	require.NoError(t, err)
	defer first.Release()
	r := first.fields[0].growing
	require.True(t, module.sealCoverageKnown)
	require.NoError(t, module.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 20, 2)}))
	r.growingStore.markFlushed(20)
	require.ErrorIs(t, module.BeforeRelease(ctx, target, 3), nodescheduler.ErrDelay)
	next := module.BindView(first.meta)
	defer next.Release()
	require.ErrorIs(t, next.Prepare(ctx, nil), nodescheduler.ErrDelay)
	require.Equal(t, 1, captures)
	require.NoError(t, module.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{
		SegmentID: 20, SealedAtDataVersion: qviews.DataVersion{StreamingVersion: 3},
	}}))
	require.ErrorIs(t, module.BeforeRelease(ctx, target, 0), nodescheduler.ErrDelay)
	require.NoError(t, module.ApplyLiveEvent(ctx, coveredThrough(3)))
	require.NoError(t, module.BeforeRelease(ctx, target, 3))
	require.NoError(t, next.Prepare(ctx, nil))
	require.Equal(t, 2, captures)
	require.Zero(t, first.meta.RequiredStreamingVersion)
	require.Empty(t, r.growingStore.segments)
}

func TestFieldInheritsSnapshotAndBufferedSealCoverage(t *testing.T) {
	ctx := t.Context()
	module := &StatsManager{provider: NewProvider(nil)}
	defer module.Close()
	version := qviews.DataVersion{StreamingVersion: 2}
	patch := mockey.Mock((*Provider).getSealedBM25Resources).Return(nil, nil).Build()
	defer patch.UnPatch()
	view := walview.VChannelWALView{
		Schema: fieldTestSchema(1, 102), RequiredStreamingVersion: 2,
		SegmentSnapshot:      walview.VisibleSegmentSnapshot{DataVersion: version},
		SyncShardAssignments: func(context.Context, int64, func(walview.VChannelResourceEvent) bool) error { return nil },
	}
	view.CaptureQueryView = func(meta *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) bool {
		require.EqualValues(t, 2, meta.RequiredStreamingVersion)
		install(view)
		require.NoError(t, module.ApplyLiveEvent(ctx, coveredThrough(4)))
		return true
	}
	binding, err := prepareTestView(t, module, view)
	require.NoError(t, err)
	defer binding.Release()
	require.EqualValues(t, 2, module.minRequiredStreamingVersion)
	require.NoError(t, module.ApplyLiveEvent(ctx, coveredThrough(3)))
	require.EqualValues(t, 4, module.appliedSealedVersion)
	require.NoError(t, binding.Prepare(ctx, nil))
	module.Close()
	require.NoError(t, module.ApplyLiveEvent(ctx, coveredThrough(5)))
	require.EqualValues(t, 4, module.appliedSealedVersion)
}

func TestShardCoverageCannotReplaceDirectSeal(t *testing.T) {
	ctx := t.Context()
	module := &StatsManager{provider: NewProvider(nil)}
	defer module.Close()
	patch := mockey.Mock((*Provider).getSealedBM25Resources).Return(nil, nil).Build()
	defer patch.UnPatch()
	binding, err := prepareTestView(t, module, walview.VChannelWALView{
		CollectionID: 1, VChannel: "v1", Schema: fieldTestSchema(1, 102),
	})
	require.NoError(t, err)
	defer binding.Release()
	target := qviews.DataVersion{StreamingVersion: 11}
	require.NoError(t, module.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 20, 2)}))
	require.NoError(t, module.ApplyLiveEvent(ctx, coveredThrough(11)))
	require.NoError(t, module.BeforeRelease(ctx, target, 11))
	segments := binding.fields[0].growing.growingStore.segments
	require.Contains(t, segments, int64(20))
	require.NoError(t, module.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{
		SegmentID: 20, SealedAtDataVersion: target,
	}}))
	require.Empty(t, segments)
}

func TestFieldCaptureReplaysConcurrentShardSeal(t *testing.T) {
	ctx := t.Context()
	module := &StatsManager{provider: NewProvider(nil)}
	defer module.Close()
	patch := mockey.Mock((*Provider).getSealedBM25Resources).Return(nil, nil).Build()
	defer patch.UnPatch()
	target := qviews.DataVersion{StreamingVersion: 3}
	insert := bm25Insert(t, 20, 2)
	view := walview.VChannelWALView{
		CollectionID: 1, VChannel: "v1", Schema: fieldTestSchema(1, 102),
		SegmentSnapshot: walview.VisibleSegmentSnapshot{DataVersion: qviews.DataVersion{StreamingVersion: 2}},
	}
	view.CaptureQueryView = func(_ *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) bool {
		// The baseline contains the insert, but sync delivers the seal only once.
		snapshot := view
		snapshot.SegmentSnapshot.Segments = []walview.VisibleSegment{{
			SegmentID: 20, PartitionID: 10, Data: walview.SegmentSnapshotData{InsertMessages: []message.ImmutableMessage{insert}},
		}}
		require.NoError(t, module.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: insert}))
		require.NoError(t, module.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{
			SegmentID: 20, SealedAtDataVersion: target,
		}}))
		require.NoError(t, module.ApplyLiveEvent(ctx, coveredThrough(3)))
		install(snapshot)
		return true
	}
	binding, err := prepareTestView(t, module, view)
	require.NoError(t, err)
	defer binding.Release()
	segments := binding.fields[0].growing.growingStore.segments
	require.Contains(t, segments, int64(20))
	require.EqualValues(t, 1, segments[20].stats[102].NumRow())
	require.Equal(t, &target, segments[20].sealedAt)
	require.NoError(t, module.BeforeRelease(ctx, target, 3))
	require.Empty(t, segments)
}

func TestFieldCaptureDoesNotBlockSealDispatcher(t *testing.T) {
	ctx := t.Context()
	module := &StatsManager{}
	defer module.Close()
	view := walview.VChannelWALView{Schema: fieldTestSchema(1)}
	view.CaptureQueryView = func(_ *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) bool {
		finished := make(chan error, 1)
		go func() {
			for id := int64(1); id <= 1024; id++ {
				err := module.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{
					SegmentID: id, SealedAtDataVersion: qviews.DataVersion{StreamingVersion: 3},
				}})
				if err != nil {
					finished <- err
					return
				}
			}
			finished <- module.ApplyLiveEvent(ctx, coveredThrough(3))
		}()
		select {
		case err := <-finished:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("seal dispatcher waited for a capture that cannot install until dispatch progresses")
		}
		require.NotNil(t, module.refresh)
		require.Len(t, module.refresh.pending, 1024)
		require.EqualValues(t, 3, module.appliedSealedVersion)
		install(view)
		require.False(t, module.refresh.capturing)
		return true
	}
	binding, err := prepareTestView(t, module, view)
	require.NoError(t, err)
	binding.Release()
	require.Nil(t, module.refresh)
}
