package walsummary

import (
	"context"
	"fmt"
	"io"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

type recordingTransformHandler struct {
	events chan wal.TransformLogStreamEvent
	done   chan struct{}
}

func (h *recordingTransformHandler) Handle(event wal.TransformLogStreamEvent) {
	h.events <- event
}
func (h *recordingTransformHandler) Close() { close(h.done) }
func newRecordingTransformHandler() *recordingTransformHandler {
	return &recordingTransformHandler{events: make(chan wal.TransformLogStreamEvent, 16), done: make(chan struct{})}
}

func TestQueryStreamWaitsForBoundedCoverage(t *testing.T) {
	manager := NewManager(ManagerConfig{})
	manager.ObserveMessage(context.Background(), newTestDeleteMessage(t, "v1", 10, 1, 10))
	stream := NewStream(manager)
	defer stream.Close()
	handler := newRecordingTransformHandler()
	sub, err := stream.Subscribe(context.Background(), wal.TransformLogSubscriptionOption{VChannel: "v1", EndTimeTick: 20, Handler: handler})
	require.NoError(t, err)
	defer sub.Close()
	select {
	case event := <-handler.events:
		require.Equal(t, uint64(10), event.Entry.GetTimeTick())
	case <-time.After(time.Second):
		t.Fatal("missing first delete")
	}
	select {
	case event := <-handler.events:
		t.Fatalf("premature bounded completion: %v", event)
	case <-time.After(20 * time.Millisecond):
	}
	manager.ObserveMessage(context.Background(), newTestDeleteMessage(t, "v1", 20, 1, 20))
	select {
	case <-handler.done:
	case <-time.After(time.Second):
		t.Fatal("bounded subscription did not complete")
	}
	require.Equal(t, uint64(20), (<-handler.events).Entry.GetTimeTick())
	require.Equal(t, uint64(20), (<-handler.events).SyncUp.TimeTick)
	select {
	case <-stream.Done():
		t.Fatal("subscription closed shared stream")
	default:
	}
}

func TestQueryStreamParentLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		manager := NewManager(ManagerConfig{})
		manager.InitLastAcked(10)
		completed := NewStreamWithContext(parent, manager)
		handler := newRecordingTransformHandler()
		_, err := completed.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{VChannel: "v1", StartAfterTimeTick: 11, EndTimeTick: 10, Handler: handler})
		require.ErrorIs(t, err, wal.ErrTransformLogInvalidReadOption)
		sub, err := completed.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{VChannel: "v1", EndTimeTick: 10, Handler: handler})
		require.NoError(t, err)
		<-handler.done
		require.NoError(t, sub.Close())

		active := NewStreamWithContext(parent, manager)
		waiting := newRecordingTransformHandler()
		sub, err = active.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{VChannel: "v2", EndTimeTick: 20, Handler: waiting})
		require.NoError(t, err)
		synctest.Wait()
		cancel(io.ErrUnexpectedEOF)
		synctest.Wait()
		require.ErrorIs(t, active.Error(), io.ErrUnexpectedEOF)
		require.NoError(t, sub.Close())

		// The completed capture detached its callback without Stream.Close.
		require.NoError(t, completed.Error())
		_, err = completed.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{VChannel: "v1", Handler: newRecordingTransformHandler()})
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})
}

func TestQueryStreamStartsAtRetainedBoundary(t *testing.T) {
	for _, end := range []uint64{5, 10, 20} {
		t.Run(fmt.Sprint(end), func(t *testing.T) {
			manager := NewManager(ManagerConfig{})
			manager.InitLastAcked(10)
			stream := NewStream(manager)
			defer stream.Close()
			handler := newRecordingTransformHandler()
			sub, err := stream.Subscribe(context.Background(), wal.TransformLogSubscriptionOption{VChannel: "v1", EndTimeTick: end, Handler: handler})
			require.NoError(t, err)
			defer sub.Close()
			if end > 10 {
				// Clamping the start must not manufacture coverage through a future end.
				select {
				case event := <-handler.events:
					t.Fatalf("premature completion: %v", event)
				case <-time.After(20 * time.Millisecond):
				}
				manager.ObserveMessage(context.Background(), newTestDeleteMessage(t, "v1", 20, 1, 20))
				require.Equal(t, uint64(20), nextTransformEvent(t, handler).Entry.GetTimeTick())
			}
			event := nextTransformEvent(t, handler)
			require.NotNil(t, event.SyncUp)
			require.Equal(t, end, event.SyncUp.TimeTick)
			select {
			case <-handler.done:
			case <-time.After(time.Second):
				t.Fatal("bounded replay did not finish")
			}
		})
	}
}

func TestQueryStreamResumesAfterGC(t *testing.T) {
	ctx := context.Background()
	manager, store := newTestManagerWithStore(t)
	manager.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", 10, 1, 10))
	require.NoError(t, persistSummary(ctx, manager))
	manager.SetDataViewRetention("v1", 10)
	manager.cfg.MaxRetentionBytes = 0
	require.NoError(t, gcSummary(ctx, manager))
	// Exercise the durable GC boundary, not only an in-memory notification.
	restored := newTestManager(t, nextTermStore(store), 1<<30)
	require.NoError(t, restored.Restore(ctx))
	restored.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", 20, 1, 20))
	require.NoError(t, persistSummary(ctx, restored))
	stream := NewStream(restored)
	defer stream.Close()
	handler := newRecordingTransformHandler()
	sub, err := stream.Subscribe(ctx, wal.TransformLogSubscriptionOption{VChannel: "v1", Handler: handler})
	require.NoError(t, err)
	defer sub.Close()
	require.Equal(t, uint64(20), nextTransformEvent(t, handler).Entry.GetTimeTick())
	require.Equal(t, uint64(20), nextTransformEvent(t, handler).SyncUp.TimeTick)
	restored.ObserveMessage(ctx, newTestDeleteMessage(t, "v1", 30, 1, 30))
	require.Equal(t, uint64(30), nextTransformEvent(t, handler).Entry.GetTimeTick())
	require.Equal(t, uint64(30), nextTransformEvent(t, handler).SyncUp.TimeTick)
	require.NoError(t, stream.Close())
	require.Nil(t, stream.reader)
	require.ErrorIs(t, stream.Error(), context.Canceled)
	require.Empty(t, handler.events)
	_, err = stream.Subscribe(ctx, wal.TransformLogSubscriptionOption{VChannel: "v1", Handler: handler})
	require.ErrorIs(t, err, context.Canceled)
}

func TestDataViewRetentionPinsMaterializedDeletes(t *testing.T) {
	manager := NewManager(ManagerConfig{MaxRetentionBytes: 0})
	manager.manifest.Chunks = []*streamingpb.PChannelSummaryChunkIndexEntry{{Generation: 1, ObjectSize: 10, Vchannels: []*streamingpb.VChannelSummaryChunkIndex{{Vchannel: "v1", Transform: &streamingpb.VChannelSummaryTransformIndex{EndTimeTick: 20}}}}}
	manager.gcFrontiers["v1"] = 100
	manager.SetDataViewRetention("v1", 9)
	require.Empty(t, manager.computeRetention(), "materialized deletes still belong to the old growing view")
	manager.SetDataViewRetention("v1", math.MaxUint64)
	require.Len(t, manager.computeRetention(), 1)
}

func TestMaterializedViewSharesDeleteRetention(t *testing.T) {
	manager := NewManager(ManagerConfig{MaxRetentionBytes: 0})
	manager.manifest.Chunks = []*streamingpb.PChannelSummaryChunkIndexEntry{{Generation: 1, ObjectSize: 10, Vchannels: []*streamingpb.VChannelSummaryChunkIndex{{Vchannel: "source", Transform: &streamingpb.VChannelSummaryTransformIndex{EndTimeTick: 20}}}}}
	manager.SetDataViewRetention("source", 100)
	manager.BindMaterializedView("source", "earlier", 10)
	manager.BindMaterializedView("source", "later", 25)
	require.Empty(t, manager.computeRetention())
	manager.AdvanceGCTimeTick("earlier", 20)
	manager.SetDataViewRetention("earlier", 12)
	require.Empty(t, manager.computeRetention())
	manager.SetDataViewRetention("earlier", 20)
	require.Len(t, manager.computeRetention(), 1)
	manager.BindMaterializedView("source", "slow", 5)
	require.Empty(t, manager.computeRetention())
	manager.ReleaseMaterializedView("slow")
	require.Len(t, manager.computeRetention(), 1)
}
