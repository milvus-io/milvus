package walsummary

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func TestQuerySnapshotStreamRejectsOtherVChannels(t *testing.T) {
	ctx := t.Context()
	view := &QuerySnapshot{vchannel: "v1"}
	stream := view.NewStream(ctx, nil, 30)
	defer stream.Close()
	handler := newRecordingTransformHandler()
	opt := wal.TransformLogSubscriptionOption{VChannel: "v2", EndTimeTick: 30, Handler: handler}
	sub, err := stream.Subscribe(ctx, opt)
	require.ErrorIs(t, err, wal.ErrTransformLogInvalidReadOption)
	require.Nil(t, sub)
	require.Empty(t, handler.events)
	select {
	case <-handler.done:
		t.Fatal("rejected subscription closed the handler")
	default:
	}

	opt.VChannel = "v1"
	sub, err = stream.Subscribe(ctx, opt)
	require.NoError(t, err)
	defer sub.Close()
	event := nextTransformEvent(t, handler)
	require.NotNil(t, event.SyncUp)
	require.EqualValues(t, 30, event.SyncUp.TimeTick)
}

func TestUnprojectedStreamAcceptsMultipleVChannels(t *testing.T) {
	manager := NewManager(ManagerConfig{})
	manager.InitLastAcked(30)
	stream := NewStream(manager)
	defer stream.Close()
	for _, vc := range []string{"v1", "v2"} {
		handler := newRecordingTransformHandler()
		sub, err := stream.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{
			VChannel: vc, EndTimeTick: 30, Handler: handler,
		})
		require.NoError(t, err)
		event := nextTransformEvent(t, handler)
		require.Equal(t, vc, event.VChannel)
		require.NotNil(t, event.SyncUp)
		require.NoError(t, sub.Close())
	}
}

func TestQuerySnapshotReplaysOnlyTargetDeletes(t *testing.T) {
	ctx := t.Context()
	manager, store := newTransformTestManagerWithStore(t)
	var released bool
	flushTransform(t, manager, "v1", 10, &released)
	manager.AdvanceGCTimeTick("v1", 10)
	manager.SetDataViewRetention("v1", 10)
	manager.cfg.MaxRetentionBytes = 0
	require.NoError(t, gcSummary(ctx, manager))

	// Mixed chunk, then a physical coverage advance with no v1 data.
	observeTransformDelete(t, manager, "v2", 15, &released)
	flushTransform(t, manager, "v1", 20, &released)
	flushTransform(t, manager, "v2", 30, &released)
	snapshot, err := ReadSnapshot(ctx, store, store.Term())
	require.NoError(t, err)
	var nilView *QuerySnapshot
	require.Zero(t, nilView.EndTimeTick())
	views := snapshot.QuerySnapshots(store, []string{"v1", "v2", "v1"})
	require.EqualValues(t, 30, views["v1"].EndTimeTick())
	require.Len(t, views["v1"].chunks, 1)
	require.Len(t, views["v2"].chunks, 2)

	stream := views["v1"].NewStream(ctx, []message.ImmutableMessage{
		newTestDeleteMessage(t, "v1", 20, 10, 20), // overlap with the durable prefix
		newTestDeleteMessage(t, "v2", 35, 10, 35),
		newTestDeleteMessage(t, "v1", 40, 10, 40),
		newTestDeleteMessage(t, "v1", 50, 10, 50),
	}, 60)
	defer stream.Close()
	require.Len(t, stream.reader.(*Manager).pending, 2, "only v1 records after durable coverage belong to this reader")
	batch, err := stream.reader.ReadTransform(ctx, "v1", 0, 40, ReadLimits{})
	require.NoError(t, err)
	require.EqualValues(t, 10, batch.FastForwardTimeTick)
	require.EqualValues(t, 40, batch.CoveredThrough)
	require.Len(t, batch.Entries, 2)
	for i, tick := range []uint64{20, 40} {
		entry := batch.Entries[i]
		require.Equal(t, tick, entry.GetTimeTick())
		require.Len(t, entry.GetDelete().GetBlocks(), 1)
		require.Equal(t, []int64{int64(tick)}, entry.GetDelete().GetBlocks()[0].GetPrimaryKeys().GetIntId().GetData())
	}
	next, err := stream.reader.ReadTransform(ctx, "v1", 40, 100, ReadLimits{})
	require.NoError(t, err)
	require.EqualValues(t, 60, next.CoveredThrough)
	require.Len(t, next.Entries, 1)
	require.EqualValues(t, 50, next.Entries[0].GetTimeTick())
}
