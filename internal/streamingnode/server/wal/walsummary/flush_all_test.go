package walsummary

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestCreateAllSnapshotsFlushesSummaryOnlyAtAdmission(t *testing.T) {
	ctx := t.Context()
	m, _ := newTestManagerWithStore(t)
	const receipt = uint64(470702719669370897)
	m.cfg.FlushMaxBytes = 1 << 20
	m.InitLastAcked(receipt - 2)
	m.ObserveMessage(ctx, plainSummaryInsert(receipt-1))
	barrier := message.NewCreateAllSnapshotsMessageBuilderV2().
		WithHeader(&message.CreateAllSnapshotsMessageHeader{JobId: 42}).
		WithBody(&message.CreateAllSnapshotsMessageBody{Name: "nightly"}).
		WithClusterLevelBroadcast(message.ClusterChannels{Channels: []string{"p"}, ControlChannel: "p_vcchan"},
			message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast().WithBroadcastID(1)
	marker := barrier.SplitIntoMutableMessage()[0].WithTimeTick(receipt).WithLastConfirmedUseMessageID().
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(receipt)))
	m.ObserveMessage(ctx, marker)
	require.NoError(t, drainSummary(ctx, m))
	require.Equal(t, receipt, m.LastAcked())
	m.ObserveMessage(ctx, plainSummaryInsert(receipt+1))
	m.ObserveMessage(ctx, notificationMessage(message.MessageTypeCreateAllSnapshots, "p_vcchan", receipt+2))
	require.NoError(t, drainSummary(ctx, m))
	require.Len(t, m.pending, 1)
	require.Equal(t, receipt, m.LastAcked())
}

func TestFlushAllSchedulesPendingSummary(t *testing.T) {
	const receipt = uint64(470702719669370897)
	marker := notificationMessage(message.MessageTypeFlushAll, "", receipt)
	t.Run("pending", func(t *testing.T) {
		ctx := t.Context()
		m, store := newTestManagerWithStore(t)
		m.cfg.FlushMaxBytes = 1 << 20
		m.InitLastAcked(receipt - 2)
		m.ObserveMessage(ctx, plainSummaryInsert(receipt-1))
		require.Positive(t, m.pendingBytes)
		require.Less(t, m.pendingBytes, m.cfg.FlushMaxBytes)

		m.ObserveMessage(ctx, marker)
		require.Equal(t, receipt-2, m.LastAcked())
		// Run only tasks already submitted by observing the marker.
		require.NoError(t, drainSummary(ctx, m))
		require.Equal(t, receipt, m.LastAcked())
		manifest, found, err := store.ReadManifest(ctx)
		require.NoError(t, err)
		require.True(t, found)
		require.Len(t, manifest.GetChunks(), 1)
		require.Equal(t, receipt, manifest.GetCoverage().GetEndTimeTick())
	})
	t.Run("empty", func(t *testing.T) {
		m, _ := newTestManagerWithStore(t)
		m.ObserveMessage(t.Context(), marker)
		require.Equal(t, receipt, m.LastAcked())
		require.False(t, m.HasPendingWork())
		require.Empty(t, m.cfg.Runtime.Scheduler.(*recordingScheduler).tasks)
	})
}

func TestFlushAllWaitsOnlyForPrecedingSummaryRecords(t *testing.T) {
	const receipt = uint64(470702719669370897)
	for _, phase := range []string{"chunk_upload", "first_manifest"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			m, store := newTestManagerWithStore(t)
			m.cfg.FlushMaxBytes = 1 << 20
			require.NoError(t, m.Restore(ctx))
			m.InitLastAcked(receipt - 2)
			if phase == "chunk_upload" {
				require.NoError(t, drainSummary(ctx, m))
			}
			m.ObserveMessage(ctx, plainSummaryInsert(receipt-1))
			m.RequestFlushThrough(receipt - 1)
			if phase == "first_manifest" {
				require.NoError(t, m.pendingSealed[0].task.Execute(ctx))
				require.False(t, m.manifestPublished)
			}

			m.ObserveMessage(ctx, notificationMessage(message.MessageTypeFlushAll, "", receipt))
			m.ObserveMessage(ctx, plainSummaryInsert(receipt+1))
			require.Equal(t, receipt-2, m.LastAcked())
			m.flushBacklog(ctx, receipt)
			require.Len(t, m.pending, 1, "the later insert is not needed to confirm FlushAll")
			require.NoError(t, drainSummary(ctx, m))
			require.Equal(t, receipt, m.LastAcked())
			m.ObserveMessage(ctx, notificationMessage(message.MessageTypeTimeTick, "", receipt+2))
			require.Equal(t, receipt, m.LastAcked())
			require.Len(t, m.pending, 1)

			manifest, found, err := store.ReadManifest(ctx)
			require.NoError(t, err)
			require.True(t, found)
			require.Len(t, manifest.GetChunks(), 1)
			require.Equal(t, receipt-1, manifest.GetCoverage().GetEndTimeTick())
		})
	}
}

func TestFlushAllWithOverlappingChunkWrites(t *testing.T) {
	for _, order := range []string{"in_order", "out_of_order"} {
		t.Run(order, func(t *testing.T) {
			ctx := t.Context()
			m, _ := newTestManagerWithStore(t)
			require.NoError(t, m.Restore(ctx))
			require.NoError(t, drainSummary(ctx, m))
			for _, tick := range []uint64{100, 300} {
				m.ObserveMessage(ctx, plainSummaryInsert(tick))
				m.RequestFlushThrough(tick)
				m.ObserveMessage(ctx, notificationMessage(message.MessageTypeFlushAll, "", tick+100))
			}
			m.ObserveMessage(ctx, plainSummaryInsert(500))
			require.Len(t, m.pendingSealed, 2)
			first, second := m.pendingSealed[0].task, m.pendingSealed[1].task
			if order == "out_of_order" {
				require.NoError(t, second.Execute(ctx))
				require.Less(t, m.LastAcked(), uint64(100))
				require.NoError(t, first.Execute(ctx))
			} else {
				require.NoError(t, first.Execute(ctx))
				require.Equal(t, uint64(200), m.LastAcked())
				require.NoError(t, second.Execute(ctx))
			}
			require.Equal(t, uint64(400), m.LastAcked())
		})
	}
}

func TestBatchSnapshotRequiresCompleteEmptySummary(t *testing.T) {
	ctx := t.Context()
	m, store := newTransformTestManagerWithStore(t)
	m.InitLastAcked(50)
	m.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", 100, 10, 1))
	require.NoError(t, persistSummary(ctx, m))
	m.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", 200, 10, 2))
	sealed := m.seal()
	m.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", 300, 10, 3))
	observeReadBarrier(m, 400)
	for _, tick := range []uint64{100, 200, 300} {
		require.False(t, m.IsTransformRangeEmpty("v1", tick-1, tick), "durable, sealed and pending Deletes all block the fast path")
	}
	require.True(t, m.IsTransformRangeEmpty("v1", 300, 400))
	require.False(t, m.IsTransformRangeEmpty("absent", 0, 400), "the range starts before initial coverage")
	require.True(t, m.IsTransformRangeEmpty("absent", 50, 400))
	require.False(t, m.IsTransformRangeEmpty("absent", 50, 401), "coverage ends before this cut")
	require.NoError(t, m.writeChunk(ctx, sealed))
	require.NoError(t, persistSummary(ctx, m))
	restored := newTestManager(t, store, 1<<30)
	require.NoError(t, restored.Restore(ctx))
	require.False(t, restored.IsTransformRangeEmpty("v1", 100, 300))
	restored.cfg.MaxRetentionBytes = 0
	restored.AdvanceGCTimeTick("v1", 300)
	restored.SetDataViewRetention("v1", 300)
	require.NoError(t, gcSummary(ctx, restored))
	require.Empty(t, restored.Manifest().GetChunks())
	require.False(t, restored.IsTransformRangeEmpty("v1", 50, 300), "retired history is not proof of an empty range")
	require.True(t, restored.IsTransformRangeEmpty("v1", 300, 400))
}
