package broadcaster

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type anchorTestProvider struct{}

func (*anchorTestProvider) PinLatest(context.Context, int64) (*viewpb.DataVersion, func(), error) {
	panic("unexpected capture")
}

func (*anchorTestProvider) PinExact(context.Context, int64, *viewpb.DataVersion) (func(), error) {
	panic("unexpected recovery")
}

const anchorControl = "p0" + funcutil.ControlChannelSuffix

func anchorTestMessage() message.BroadcastMutableMessage {
	paramtable.Init()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	return message.NewAlterCollectionMessageBuilderV2().
		WithHeader(&message.AlterCollectionMessageHeader{CollectionId: 42}).
		WithBody(&message.AlterCollectionMessageBody{}).
		WithBroadcast([]string{"v1", "v2", anchorControl}, message.OptBuildBroadcastAckBarrier(),
			message.OptBuildBroadcastDataViewAnchor(42)).
		MustBuildBroadcast().WithBroadcastID(99)
}

func TestDataViewAnchorShardACK(t *testing.T) {
	mockey.PatchConvey("each durable ACK owns its original version and metadata", t, func() {
		msg := anchorTestMessage()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		var captures, releases, callbacks atomic.Int32
		mockey.Mock((*anchorTestProvider).PinLatest).To(func(_ *anchorTestProvider, _ context.Context, id int64) (*viewpb.DataVersion, func(), error) {
			require.EqualValues(t, 42, id)
			n := captures.Add(1)
			if n == 1 {
				return nil, nil, merr.ErrServiceNotReady
			}
			return &viewpb.DataVersion{CompactVersion: int64(n)}, func() { releases.Add(1) }, nil
		}).Build()
		once := registry.ResolvedMessageAckOnceMetaCallback(func(_ context.Context, m message.ImmutableMessage, v *viewpb.DataVersion) (*anypb.Any, error) {
			if m.VChannel() == anchorControl {
				require.Nil(t, v)
				return nil, nil
			}
			if callbacks.Add(1) == 1 {
				return nil, merr.ErrServiceUnavailable
			}
			v.CompactVersion = 100 // A callback cannot mutate the stored version.
			return anypb.New(wrapperspb.String(m.VChannel()))
		})
		mockey.Mock(registry.ResolveMessageAckOnceMetaCallback).Return(once, nil).Build()

		var durable *streamingpb.BroadcastTask
		failSave := true
		mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ *schemaTestCatalog, _ context.Context, _ uint64, row *streamingpb.BroadcastTask) error {
			if failSave {
				failSave = false
				return context.DeadlineExceeded
			}
			durable = proto.CloneOf(row)
			return nil
		}).Build()
		bm := newBroadcastTaskManager(nil)
		defer bm.Close()
		first := schemaTestAck(msg, "v1", 20)
		require.ErrorIs(t, bm.Ack(ctx, first), merr.ErrServiceNotReady)
		require.NoError(t, bm.AttachDataViewAnchor(ctx, &anchorTestProvider{}))
		require.ErrorIs(t, bm.Ack(ctx, first), merr.ErrServiceNotReady)
		require.ErrorIs(t, bm.Ack(ctx, first), merr.ErrServiceUnavailable)
		require.EqualValues(t, 1, releases.Load())
		require.ErrorIs(t, bm.Ack(ctx, schemaTestAck(msg, "v2", 25)), context.DeadlineExceeded)
		require.EqualValues(t, 1, releases.Load())
		require.NoError(t, bm.Ack(ctx, schemaTestAck(msg, "v2", 26)))
		require.EqualValues(t, 3, captures.Load())
		require.Zero(t, durable.AckedVchannelBitmap[findIdxOfVChannel("v1", msg.BroadcastHeader().VChannels)])
		require.EqualValues(t, 25, durable.AckedCheckpoints[findIdxOfVChannel("v2", msg.BroadcastHeader().VChannels)].TimeTick)
		require.NoError(t, bm.Ack(ctx, first))
		require.NoError(t, bm.Ack(ctx, first))

		final := make(chan map[string]*message.AppendResult, 1)
		mockey.Mock(registry.CallMessageAckCallback).To(func(_ context.Context, _ message.BroadcastMutableMessage, results map[string]*message.AppendResult) error {
			final <- results
			return nil
		}).Build()
		require.NoError(t, bm.Ack(ctx, schemaTestAck(msg, anchorControl, 90)))
		result, err := bm.tasks[99].BlockUntilDone(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 4, result.AppendResults["v1"].AckDataVersion.CompactVersion)
		got := <-final
		require.EqualValues(t, 3, got["v2"].AckDataVersion.CompactVersion)
		require.Nil(t, got[anchorControl].AckDataVersion)
		require.EqualValues(t, 20, got["v1"].TimeTick)
		metadata := &wrapperspb.StringValue{}
		require.NoError(t, got["v1"].AckOnceMeta.UnmarshalTo(metadata))
		require.Equal(t, "v1", metadata.Value)
		require.EqualValues(t, 3, callbacks.Load())
		require.EqualValues(t, 3, releases.Load())
		require.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, durable.State)
		require.NoError(t, bm.Ack(ctx, first))
		require.EqualValues(t, 4, captures.Load())
	})
}

func TestDataViewAnchorIndependentCaptures(t *testing.T) {
	mockey.PatchConvey("a slow pin blocks duplicate captures of the same shard only", t, func() {
		msg := anchorTestMessage()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		started, resume := make(chan struct{}), make(chan struct{})
		var pins, releases atomic.Int32
		mockey.Mock((*anchorTestProvider).PinLatest).To(func(_ *anchorTestProvider, ctx context.Context, _ int64) (*viewpb.DataVersion, func(), error) {
			n := pins.Add(1)
			if n == 1 {
				close(started)
				select {
				case <-resume:
				case <-ctx.Done():
					return nil, nil, ctx.Err()
				}
			}
			return &viewpb.DataVersion{StreamingVersion: int64(n)}, func() { releases.Add(1) }, nil
		}).Build()
		mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).Return(nil).Build()
		bm := newBroadcastTaskManager(nil)
		require.NoError(t, bm.AttachDataViewAnchor(ctx, &anchorTestProvider{}))
		task, created := bm.getOrAddBroadcastTask(ctx, msg, 99, bm.resourceKeyLocker.Lock())
		require.True(t, created)
		require.NoError(t, task.FastAck(ctx, nil))
		require.Zero(t, pins.Load())
		first := schemaTestAck(msg, "v1", 10)
		done := make(chan error, 2)
		go func() { done <- bm.Ack(ctx, first) }()
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		expired, stop := context.WithCancel(ctx)
		stop()
		require.ErrorIs(t, task.Ack(expired, first), context.Canceled)
		go func() { done <- bm.Ack(ctx, first) }()
		require.NoError(t, bm.Ack(ctx, schemaTestAck(msg, "v2", 11)))
		close(resume)
		require.NoError(t, <-done)
		require.NoError(t, <-done)
		require.EqualValues(t, 2, pins.Load())
		require.Zero(t, releases.Load())
		bm.Close()
		require.EqualValues(t, 2, releases.Load())
	})
}

func TestDataViewAnchorRecovery(t *testing.T) {
	mockey.PatchConvey("a recovered all-ACK task must restore each exact version before AckAll", t, func() {
		msg := anchorTestMessage()
		row := createNewWaitAckBroadcastTaskFromMessage(msg, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED, []byte{1, 1, 1})
		var shards []int
		for idx, ch := range msg.BroadcastHeader().VChannels {
			if ch != anchorControl {
				shards = append(shards, idx)
			}
		}
		row.AckedCheckpoints[shards[0]].AckDataVersion = &viewpb.DataVersion{StreamingVersion: 5}
		var held, calls, saves atomic.Int32
		var versions []int64
		mockey.Mock((*anchorTestProvider).PinExact).To(func(_ *anchorTestProvider, _ context.Context, _ int64, v *viewpb.DataVersion) (func(), error) {
			versions = append(versions, v.StreamingVersion)
			if len(versions) == 2 {
				return nil, merr.ErrDataIntegrity
			}
			held.Add(1)
			return func() { held.Add(-1) }, nil
		}).Build()
		var badLifetime atomic.Bool
		mockey.Mock(registry.CallMessageAckCallback).To(func(_ context.Context, _ message.BroadcastMutableMessage, _ map[string]*message.AppendResult) error {
			if held.Load() != 2 {
				badLifetime.Store(true)
			}
			calls.Add(1)
			return nil
		}).Build()
		mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ *schemaTestCatalog, _ context.Context, _ uint64, _ *streamingpb.BroadcastTask) error {
			if held.Load() != 2 {
				badLifetime.Store(true)
			}
			if saves.Add(1) == 1 {
				return context.DeadlineExceeded
			}
			return nil
		}).Build()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		bm := newBroadcastTaskManager([]*streamingpb.BroadcastTask{row})
		defer bm.Close()
		task := bm.tasks[99]
		provider := &anchorTestProvider{}
		require.ErrorIs(t, bm.AttachDataViewAnchor(ctx, provider), merr.ErrDataIntegrity)
		task.mu.Lock()
		task.task.AckedCheckpoints[shards[1]].AckDataVersion = &viewpb.DataVersion{StreamingVersion: 6}
		task.mu.Unlock()
		require.ErrorIs(t, bm.AttachDataViewAnchor(ctx, provider), merr.ErrDataIntegrity)
		requireNoResult(t, task.allAcked, 10*time.Millisecond, "recovery released an unpinned ACK")
		require.NoError(t, bm.AttachDataViewAnchor(ctx, provider))
		_, err := task.BlockUntilDone(ctx)
		require.NoError(t, err)
		require.NoError(t, bm.AttachDataViewAnchor(ctx, provider))
		require.Equal(t, []int64{5, 6, 6}, versions)
		require.False(t, badLifetime.Load())
		require.EqualValues(t, 1, calls.Load())
		require.EqualValues(t, 2, saves.Load())
		require.Zero(t, held.Load())
	})
}

func TestDataViewAnchorPriorShardPublication(t *testing.T) {
	mockey.PatchConvey("only an earlier unpublished operation on this shard delays capture", t, func() {
		msg := anchorTestMessage()
		previous := createTruncateBroadcastTask(33, []string{"v1", "v3"})
		previous.State = streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED
		older := newBroadcastTaskFromProto(previous, newBroadcasterMetrics(), nil)
		older.copyAndSetAckedCheckpoints(newTruncateCollectionAckMessage(33, "v1"))
		bm := newBroadcastTaskManager([]*streamingpb.BroadcastTask{older.task})
		defer bm.Close()
		ctx := t.Context()
		mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).Return(nil).Build()
		mockey.Mock((*anchorTestProvider).PinLatest).Return(&viewpb.DataVersion{CompactVersion: 8}, func() {}, nil).Build()
		require.NoError(t, bm.AttachDataViewAnchor(ctx, &anchorTestProvider{}))
		require.NoError(t, bm.checkPriorShardPublication(schemaTestAck(msg, "v1", 99)))
		require.ErrorIs(t, bm.Ack(ctx, schemaTestAck(msg, "v1", 101)), merr.ErrServiceNotReady)
		require.NoError(t, bm.Ack(ctx, schemaTestAck(msg, "v2", 102)))
		require.NoError(t, bm.tasks[33].MarkAckCallbackDone(ctx))
		require.NoError(t, bm.Ack(ctx, schemaTestAck(msg, "v1", 101)))
	})
}

func TestDataViewAnchorPartialRecovery(t *testing.T) {
	mockey.PatchConvey("replay keeps a durable shard checkpoint when the next shard advances", t, func() {
		msg := anchorTestMessage()
		channels := msg.BroadcastHeader().VChannels
		row := createNewWaitAckBroadcastTaskFromMessage(msg, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED, []byte{1, 1, 1})
		pending := findIdxOfVChannel("v2", channels)
		row.AckedVchannelBitmap[pending] = 0
		row.AckedCheckpoints[pending] = nil
		first := row.AckedCheckpoints[findIdxOfVChannel("v1", channels)]
		first.AckDataVersion = &viewpb.DataVersion{StreamingVersion: 7}
		first.TimeTick = 10
		var released atomic.Int32
		release := func() { released.Add(1) }
		exact := mockey.Mock((*anchorTestProvider).PinExact).Return(release, nil).Build()
		latest := mockey.Mock((*anchorTestProvider).PinLatest).Return(&viewpb.DataVersion{StreamingVersion: 8}, release, nil).Build()
		mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).Return(nil).Build()
		mockey.Mock(registry.CallMessageAckCallback).Return(nil).Build()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		bm := newBroadcastTaskManager([]*streamingpb.BroadcastTask{row})
		defer bm.Close()
		require.NoError(t, bm.AttachDataViewAnchor(ctx, &anchorTestProvider{}))
		require.NoError(t, bm.Ack(ctx, schemaTestAck(msg, "v1", 99)))
		require.NoError(t, bm.Ack(ctx, schemaTestAck(msg, "v2", 20)))
		result, err := bm.tasks[99].BlockUntilDone(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 10, result.AppendResults["v1"].TimeTick)
		require.EqualValues(t, 7, result.AppendResults["v1"].AckDataVersion.StreamingVersion)
		require.EqualValues(t, 8, result.AppendResults["v2"].AckDataVersion.StreamingVersion)
		require.Equal(t, 1, exact.Times())
		require.Equal(t, 1, latest.Times())
		require.EqualValues(t, 2, released.Load())
	})
}

func TestAckOnceFailureDoesNotCommitWithAnotherShard(t *testing.T) {
	mockey.PatchConvey("a failed predecessor has no durable ACK", t, func() {
		paramtable.Init()
		resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
		registry.ResetRegistration()
		defer registry.ResetRegistration()
		registry.RegisterTruncateCollectionV2AckOnceCallback(func(_ context.Context, result message.AckResultTruncateCollectionMessageV2) error {
			if result.Message.VChannel() == "v1" {
				return context.DeadlineExceeded
			}
			return nil
		})
		mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).Return(nil).Build()
		task := newBroadcastTaskFromProto(createTruncateBroadcastTask(73, []string{"v1", "v2"}), newBroadcasterMetrics(), nil)
		require.ErrorIs(t, task.Ack(t.Context(), newTruncateCollectionAckMessage(73, "v1")), context.DeadlineExceeded)
		require.NoError(t, task.Ack(t.Context(), newTruncateCollectionAckMessage(73, "v2")))
		require.Zero(t, task.shardAckTimeTick("v1"))
		require.EqualValues(t, 100, task.shardAckTimeTick("v2"))
	})
}
