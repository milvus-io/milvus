package growingruntime

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

func TestDrainDeleteReplayReadFailure(t *testing.T) {
	patch := mockey.Mock((*walsummary.Manager).ReadTransform).Return(walsummary.TransformBatch{}, walsummary.ErrStoreCorrupted).Build()
	defer patch.UnPatch()
	stream := walsummary.NewStream(walsummary.NewManager(walsummary.ManagerConfig{}))
	defer stream.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err := drainDeleteReplay(ctx, walview.VChannelWALView{VChannel: "v", BaseTransformTimeTick: 10, TransformLogStream: stream})
	require.ErrorIs(t, err, walsummary.ErrStoreCorrupted)
	require.NoError(t, ctx.Err(), "read failure must wake the bootstrap caller without a data event")
}

type staticTransformStream struct {
	entries  []uint64
	syncTick uint64
	lastOpt  wal.TransformLogSubscriptionOption
	closed   bool
}

type noopTransformSub struct{ vc string }

func (s noopTransformSub) ID() int64        { return 0 }
func (s noopTransformSub) VChannel() string { return s.vc }
func (s noopTransformSub) Close() error     { return nil }

func (s *staticTransformStream) Subscribe(_ context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
	s.lastOpt = opt
	go func() {
		for _, ts := range s.entries {
			opt.Handler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: ts}})
		}
		opt.Handler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: s.syncTick}})
	}()
	return noopTransformSub{vc: opt.VChannel}, nil
}

func (s *staticTransformStream) Done() <-chan struct{} { return make(chan struct{}) }
func (s *staticTransformStream) Error() error          { return nil }
func (s *staticTransformStream) Close() error          { s.closed = true; return nil }

func TestDrainDeleteReplayParentThenTarget(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	// Prewarm skips target stream while still draining parent replay.
	parent := &staticTransformStream{entries: []uint64{11, 20, 60}, syncTick: 60}
	target := &staticTransformStream{entries: []uint64{110}, syncTick: 120}
	entries, err := drainDeleteReplay(ctx, walview.VChannelWALView{
		VChannel:                  "p1_1v1",
		BaseTransformTimeTick:     120,
		SkipTargetTransformReplay: true,
		ParentTransformReplay: &walview.ParentTransformReplay{
			Stream:             parent,
			VChannel:           "p0_1v0",
			StartAfterTimeTick: 10,
			EndTimeTick:        60,
		},
		TransformLogStream: target,
	})
	require.NoError(t, err)
	require.True(t, parent.closed)
	require.Len(t, entries, 3)

	// Cutover drains parent then target starting at max(DeleteReplayStartAfter, SplitSwitchTimeTick).
	parent2 := &staticTransformStream{entries: []uint64{15, 50}, syncTick: 60}
	target2 := &staticTransformStream{entries: []uint64{110, 120}, syncTick: 130}
	entries, err = drainDeleteReplay(ctx, walview.VChannelWALView{
		VChannel:                       "p1_1v1",
		DeleteReplayStartAfterTimeTick: 100,
		BaseTransformTimeTick:          130,
		SplitSwitchTimeTick:            60,
		ParentTransformReplay: &walview.ParentTransformReplay{
			Stream:             parent2,
			VChannel:           "p0_1v0",
			StartAfterTimeTick: 10,
			EndTimeTick:        60,
		},
		TransformLogStream: target2,
	})
	require.NoError(t, err)
	require.Len(t, entries, 4)
	require.EqualValues(t, 15, entries[0].GetTimeTick())
	require.EqualValues(t, 120, entries[3].GetTimeTick())
	require.EqualValues(t, 100, target2.lastOpt.StartAfterTimeTick)
}
