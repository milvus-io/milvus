package queryresource

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestQueryRuntimeAdvanceRejectsNonMonotonicWatermark(t *testing.T) {
	runtime := NewQueryRuntime(&recordingModule{})
	runtime.Advance(qviews.DataVersion{StreamingVersion: 10})
	require.Panics(t, func() {
		runtime.Advance(qviews.DataVersion{StreamingVersion: 9})
	})
}

func TestClosedQueryRuntimeRejectsInitializationAndLiveEvents(t *testing.T) {
	runtime := NewQueryRuntime(&recordingModule{})
	runtime.Close()
	require.ErrorIs(t, runtime.Initialize(t.Context(), walview.VChannelWALView{}), context.Canceled)
	require.False(t, runtime.ObserveEvent(context.Background(), walview.VChannelResourceEvent{}))
}

func TestQueryRuntimeAdvanceBeforeReadyBroadcastsAfterInitialize(t *testing.T) {
	module := &recordingModule{}
	runtime := NewQueryRuntime(module)

	advance := qviews.DataVersion{StreamingVersion: 12}
	runtime.Advance(advance)
	require.NoError(t, runtime.Initialize(context.Background(), testWALView(1, "ch", qviews.DataVersion{StreamingVersion: 10})))
	require.Equal(t, []qviews.DataVersion{advance}, module.advancedVersions())
	runtime.Close()
}

func TestQueryRuntimeCloseUnblocksFullLiveEventBuffer(t *testing.T) {
	runtime := NewQueryRuntime(&recordingModule{})
	runtime.pendingLimit = 1
	require.True(t, runtime.ObserveEvent(context.Background(), walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 1},
	}))

	accepted := make(chan bool, 1)
	go func() {
		accepted <- runtime.ObserveEvent(context.Background(), walview.VChannelResourceEvent{
			SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 2},
		})
	}()

	select {
	case <-accepted:
		t.Fatal("second live event should wait for buffer capacity")
	case <-time.After(20 * time.Millisecond):
	}
	runtime.Close()
	select {
	case ok := <-accepted:
		require.False(t, ok)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for blocked observer")
	}
}

func TestQueryRuntimeInitialBatchAndReadyEventsUseSameConsumer(t *testing.T) {
	module := &recordingModule{}
	runtime := NewQueryRuntime(module)

	require.True(t, runtime.ObserveEvent(context.Background(), walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 1},
	}))
	require.NoError(t, runtime.Initialize(context.Background(), testWALView(1, "ch", qviews.DataVersion{StreamingVersion: 10})))
	require.Equal(t, []int64{1}, module.segmentIDs())

	require.True(t, runtime.ObserveEvent(context.Background(), walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 2},
	}))
	require.Eventually(t, func() bool {
		return len(module.segmentIDs()) == 2
	}, time.Second, time.Millisecond)
	require.Equal(t, []int64{1, 2}, module.segmentIDs())
	runtime.Close()
}

func TestManagerQueuedMessageDoesNotRetainAck(t *testing.T) {
	id := walimplstest.NewTestMessageID(10)
	insert := message.CreateTestInsertMessage(t, 1, 2, 20, id).IntoImmutableMessage(id)
	decodedBody := message.MustAsImmutableInsertMessageV1(insert).MustBody()
	txnContext := message.TxnContext{TxnID: 1}
	begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().WithTxnContext(txnContext).WithTimeTick(10).
		WithLastConfirmed(id).IntoImmutableMessage(id)
	commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).
		MustBuildMutable().WithTxnContext(txnContext).WithTimeTick(30).
		WithLastConfirmed(id).IntoImmutableMessage(walimplstest.NewTestMessageID(11))
	builder := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin))
	builder.Add(insert)
	txn, err := builder.Build(message.MustAsImmutableCommitTxnMessageV2(commit))
	require.NoError(t, err)

	for _, raw := range []message.ImmutableMessage{insert, txn} {
		t.Run(raw.MessageType().String(), func(t *testing.T) {
			module := &messageRecordingModule{}
			runtime := NewQueryRuntime(module)
			defer runtime.Close()
			manager := &Manager{runtime: runtime}
			tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
			owner := tracker.Track(raw)
			defer owner.Release()
			manager.ObserveEvent(context.Background(), walview.VChannelResourceEvent{Message: owner.Message()})
			require.Len(t, runtime.pending, 1)
			queued := runtime.pending[0].Message
			require.Same(t, raw, queued)
			owner.Release()
			require.Zero(t, tracker.Pending(), "query backlog must not retain persistence Ack")
			require.Equal(t, raw.TimeTick(), tracker.CompletedPoint().TimeTick)

			// Payload decoding and txn commit timestamps remain valid after Ack.
			count := 0
			require.NoError(t, walview.ForEachSegmentInsertMessage(t.Context(), queued, 1, func(selected walview.SegmentInsertMessage) error {
				count++
				require.Equal(t, raw.TimeTick(), selected.TimeTick)
				body, err := selected.RowsReader.ReadRows(context.Background(), nil, selected.Rows)
				require.NoError(t, err)
				require.Equal(t, uint64(2), body.GetNumRows())
				require.Equal(t, decodedBody.RowIDs, body.RowIDs, "retained row identity remains usable after persistence Ack")
				return nil
			}))
			require.Equal(t, 1, count)
			require.NoError(t, runtime.Initialize(context.Background(), testWALView(1, "v1", qviews.DataVersion{})))
			require.Equal(t, raw.TimeTick(), module.timeTick)
		})
	}
}

func testWALView(collectionID int64, vchannel string, version qviews.DataVersion) walview.VChannelWALView {
	return walview.VChannelWALView{
		CollectionID: collectionID,
		VChannel:     vchannel,
		SegmentSnapshot: walview.VisibleSegmentSnapshot{
			CollectionID: collectionID,
			VChannel:     vchannel,
			DataVersion:  version,
		},
	}
}

type recordingModule struct {
	mu       sync.Mutex
	segments []int64
	advances []qviews.DataVersion
}

func (m *recordingModule) Prepare(context.Context, walview.VChannelWALView) error { return nil }
func (m *recordingModule) ApplyLiveEvent(_ context.Context, event walview.VChannelResourceEvent) error {
	if event.SegmentSealed == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.segments = append(m.segments, event.SegmentSealed.SegmentID)
	return nil
}

func (m *recordingModule) Advance(version qviews.DataVersion) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.advances = append(m.advances, version)
}
func (m *recordingModule) Close() {}
func (m *recordingModule) segmentIDs() []int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]int64(nil), m.segments...)
}

func (m *recordingModule) advancedVersions() []qviews.DataVersion {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]qviews.DataVersion(nil), m.advances...)
}

type messageRecordingModule struct {
	timeTick uint64
}

func (*messageRecordingModule) Prepare(context.Context, walview.VChannelWALView) error { return nil }
func (m *messageRecordingModule) ApplyLiveEvent(_ context.Context, event walview.VChannelResourceEvent) error {
	m.timeTick = event.Message.TimeTick()
	return nil
}
func (*messageRecordingModule) Advance(qviews.DataVersion) {}
func (*messageRecordingModule) Close()                     {}

func TestQueryRuntimeBarrierFollowsObservedEvents(t *testing.T) {
	module := &recordingModule{}
	runtime := NewQueryRuntime(module)
	defer runtime.Close()
	var captured walview.VChannelWALView
	patch := mockey.Mock((*recordingModule).Prepare).To(func(_ *recordingModule, _ context.Context, view walview.VChannelWALView) error {
		captured = view
		return nil
	}).Build()
	defer patch.UnPatch()
	require.True(t, runtime.ObserveEvent(context.Background(), walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 1}}))
	view := testWALView(1, "ch", qviews.DataVersion{})
	locked := false
	view.WithResourceEventLock = func(fn func()) { locked = true; fn() }
	require.NoError(t, runtime.Initialize(context.Background(), view))
	require.True(t, runtime.ObserveEvent(context.Background(), walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 2}}))
	require.NoError(t, captured.ResourceEventBarrier(context.Background()))
	require.True(t, locked)
	require.Equal(t, []int64{1, 2}, module.segmentIDs())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, captured.ResourceEventBarrier(ctx), context.Canceled)
}

func TestPrepareQueryViewStreamingVersion(t *testing.T) {
	runtime := NewQueryRuntime(&recordingModule{})
	defer runtime.Close()
	require.NoError(t, (*QueryRuntime)(nil).PrepareQueryView(t.Context()))
	require.ErrorIs(t, runtime.PrepareQueryViewForVersion(t.Context(), 42), context.Canceled)
	var events []walview.VChannelResourceEvent
	var observe func(*QueryRuntime, context.Context, walview.VChannelResourceEvent) bool
	locked := false
	patch := mockey.Mock((*QueryRuntime).ObserveEvent).Origin(&observe).To(func(r *QueryRuntime, ctx context.Context, e walview.VChannelResourceEvent) bool {
		if e.SealedVersionCovered != nil || e.Barrier != nil {
			require.True(t, locked)
		}
		events = append(events, e)
		return observe(r, ctx, e)
	}).Build()
	defer patch.UnPatch()
	view := testWALView(1, "ch", qviews.DataVersion{})
	view.WithResourceEventLock = func(fn func()) {
		locked = true
		fn()
		locked = false
	}
	view.SyncShardAssignments = func(_ context.Context, version int64, enqueue func(walview.VChannelResourceEvent) bool) error {
		switch version {
		case 43:
			return context.DeadlineExceeded
		case 44:
			return nil // Already synced, but cancellation will reject the coverage event.
		}
		require.True(t, enqueue(walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{SegmentID: version + 1}}))
		return nil
	}
	require.NoError(t, runtime.Initialize(t.Context(), view))
	require.NoError(t, runtime.PrepareQueryView(t.Context()))
	require.NoError(t, runtime.PrepareQueryViewForVersion(t.Context(), 42))
	require.ErrorIs(t, runtime.PrepareQueryViewForVersion(t.Context(), 43), context.DeadlineExceeded)
	require.Len(t, events, 6)
	for i, version := range []int64{0, 42} {
		require.Equal(t, version+1, events[3*i].SegmentSealed.SegmentID)
		require.Equal(t, version, events[3*i+1].SealedVersionCovered.StreamingVersion)
		require.NotNil(t, events[3*i+2].Barrier)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, runtime.PrepareQueryViewForVersion(ctx, 44), context.Canceled)
	require.Len(t, events, 7, "a rejected coverage event must not be followed by a barrier")
	require.EqualValues(t, 44, events[6].SealedVersionCovered.StreamingVersion)
}

func TestQueryRuntimeCancelBlockedObserver(t *testing.T) {
	runtime := NewQueryRuntime(&recordingModule{})
	defer runtime.Close()
	runtime.pendingLimit = 1
	event := walview.VChannelResourceEvent{QueryBarrier: &walview.QueryBarrierEvent{TimeTick: 1}}
	require.True(t, runtime.ObserveEvent(t.Context(), event))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	accepted := make(chan bool, 1)
	go func() { accepted <- runtime.ObserveEvent(ctx, event) }()
	select {
	case <-accepted:
		t.Fatal("full queue accepted an event")
	case <-time.After(20 * time.Millisecond):
	}
	cancel()
	select {
	case ok := <-accepted:
		require.False(t, ok)
	case <-time.After(time.Second):
		t.Fatal("canceled observer is still waiting")
	}
	require.Len(t, runtime.pending, 1)
}

func TestCanceledInitializationLeavesRuntimeUnprepared(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	runtime := NewQueryRuntime()
	defer runtime.Close()
	require.ErrorIs(t, runtime.Initialize(ctx, walview.VChannelWALView{}), context.Canceled)
	require.ErrorIs(t, runtime.PrepareQueryViewForVersion(t.Context(), 10), context.Canceled)
}

func TestPrepareSplitQueryViewEmitsSealedVersionCoveredAfterSplitSourceSync(t *testing.T) {
	runtime := NewQueryRuntime(&recordingModule{})
	defer runtime.Close()
	require.NoError(t, (*QueryRuntime)(nil).PrepareSplitQueryView(t.Context(), qviews.DataVersion{StreamingVersion: 5}, 2))
	require.ErrorIs(t, runtime.PrepareSplitQueryView(t.Context(), qviews.DataVersion{StreamingVersion: 5}, 2), context.Canceled)

	var events []walview.VChannelResourceEvent
	var observe func(*QueryRuntime, context.Context, walview.VChannelResourceEvent) bool
	locked := false
	patch := mockey.Mock((*QueryRuntime).ObserveEvent).Origin(&observe).To(func(r *QueryRuntime, ctx context.Context, e walview.VChannelResourceEvent) bool {
		if e.SealedVersionCovered != nil || e.Barrier != nil {
			require.True(t, locked)
		}
		events = append(events, e)
		return observe(r, ctx, e)
	}).Build()
	defer patch.UnPatch()

	view := testWALView(1, "t1", qviews.DataVersion{StreamingVersion: 5})
	view.WithResourceEventLock = func(fn func()) {
		locked = true
		fn()
		locked = false
	}
	view.SyncSplitSource = func(_ context.Context, target qviews.DataVersion, enqueue func(walview.VChannelResourceEvent) bool) error {
		if target.StreamingVersion == 99 {
			return context.DeadlineExceeded
		}
		require.True(t, enqueue(walview.VChannelResourceEvent{
			SegmentSealed: &walview.SegmentSealedEvent{
				SegmentID:           505,
				SealedAtDataVersion: target,
				FromSplitSource:     true,
			},
			FromSplitSource: true,
		}))
		return nil
	}
	view.SyncShardAssignments = func(_ context.Context, required int64, enqueue func(walview.VChannelResourceEvent) bool) error {
		if required == 88 {
			return context.DeadlineExceeded
		}
		require.True(t, enqueue(walview.VChannelResourceEvent{
			SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 600 + required},
		}))
		return nil
	}

	require.NoError(t, runtime.Initialize(t.Context(), view))
	require.True(t, runtime.HasSplitSource())

	target := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 1}
	require.NoError(t, runtime.PrepareSplitQueryView(t.Context(), target, 3))
	require.Len(t, events, 5)
	require.EqualValues(t, 505, events[0].SegmentSealed.SegmentID)
	require.True(t, events[0].FromSplitSource)
	require.NotNil(t, events[1].SplitSourceCovered)
	require.Equal(t, target, events[1].SplitSourceCovered.DataVersion)
	require.EqualValues(t, 603, events[2].SegmentSealed.SegmentID)
	require.EqualValues(t, 3, events[3].SealedVersionCovered.StreamingVersion)
	require.NotNil(t, events[4].Barrier)

	require.ErrorIs(t, runtime.PrepareSplitQueryView(t.Context(), qviews.DataVersion{StreamingVersion: 99}, 3), context.DeadlineExceeded)
	require.ErrorIs(t, runtime.PrepareSplitQueryView(t.Context(), target, 88), context.DeadlineExceeded)
}
