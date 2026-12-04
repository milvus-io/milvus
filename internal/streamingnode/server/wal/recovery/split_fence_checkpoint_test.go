package recovery

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	mixcoordclient "github.com/milvus-io/milvus/internal/distributed/mixcoord/client"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitseed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	streamingtypes "github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func TestSplitFenceRequiresDurableL0FinalL1AndCurrentOwner(t *testing.T) {
	future := syncutil.NewFuture[types.MixCoordClient]()
	future.Set(&mixcoordclient.Client{})
	resource.InitForTest(t, resource.OptMixCoordClient(future))
	const fence uint64 = 150
	source := "p_1v0"
	msg := message.NewFenceSplitMessageBuilderV2().WithVChannel(source).WithHeader(&message.FenceSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: source, TargetVchannels: []string{"a", "b"}}).WithBody(&message.FenceSplitMessageBody{}).MustBuildMutable().WithTimeTick(fence).WithLastConfirmed(rmq.NewRmqID(40)).IntoImmutableMessage(rmq.NewRmqID(50))
	catalog := mock_metastore.NewMockStreamingNodeCataLog(t)
	meta := &streamingpb.VChannelMeta{Vchannel: source, State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, Split: &streamingpb.VChannelSplitState{SplitTaskId: 2, FenceTimeTick: fence}}
	var readErr error
	catalog.EXPECT().GetVChannelBase(mock.Anything, "p", source).RunAndReturn(func(context.Context, string, string) (*streamingpb.VChannelMeta, error) {
		return meta, readErr
	})
	manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{PChannel: "p"})
	require.NoError(t, err)
	defer manager.Close()
	var module *vchannel.VChannelRecoveryModule
	lookup := mockey.Mock((*vchannel.PChannelRecoveryManager).Module).To(func(_ *vchannel.PChannelRecoveryManager, _ string) *vchannel.VChannelRecoveryModule { return module }).Build()
	defer lookup.UnPatch()
	var final uint64
	growing := mockey.Mock((*vchannel.VChannelRecoveryModule).GrowingTransformStartAfterTimeTick).To(func(_ *vchannel.VChannelRecoveryModule, excluded int64) uint64 {
		require.Zero(t, excluded)
		return final
	}).Build()
	defer growing.UnPatch()
	module = &vchannel.VChannelRecoveryModule{}
	export := mockey.Mock(splitseed.Export).Return(context.DeadlineExceeded).Build()
	defer export.UnPatch()
	attempts := 0
	rpc := mockey.Mock((*mixcoordclient.Client).UpdateChannelCheckpoint).To(func(_ *mixcoordclient.Client, ctx context.Context, req *datapb.UpdateChannelCheckpointRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
		attempts++
		require.Equal(t, source, req.GetVChannel())
		require.EqualValues(t, 2, req.GetSplitTaskId())
		require.Equal(t, paramtable.GetNodeID(), req.GetBase().GetSourceID())
		require.True(t, proto.Equal(utility.NewMessagePosition(msg, source), req.GetPosition()))
		if attempts == 1 {
			return merr.Status(merr.ErrChannelNotAvailable), nil
		}
		return merr.Success(), nil
	}).Build()
	defer rpc.UnPatch()
	r := &recoveryStorageImpl{writerCatalog: catalog, vchannelManager: manager, channel: streamingtypes.PChannelInfo{Name: "p"}}
	require.ErrorIs(t, r.prepareFenceSeed(t.Context(), msg), nodescheduler.ErrDelay)
	meta.TransformMaterializedTimeTick = fence
	require.ErrorIs(t, r.prepareFenceSeed(t.Context(), msg), nodescheduler.ErrDelay)
	final = fence
	require.ErrorIs(t, r.prepareFenceSeed(t.Context(), msg), context.DeadlineExceeded)
	require.Zero(t, attempts)
	export.Return(nil)
	require.ErrorIs(t, r.prepareFenceSeed(t.Context(), msg), merr.ErrChannelNotAvailable)
	require.NoError(t, r.prepareFenceSeed(t.Context(), msg))
	meta.Split.FenceTimeTick = fence - 1
	require.NoError(t, r.prepareFenceSeed(t.Context(), msg), "a retried append cannot replace the first fence position")
	meta.Split.FenceTimeTick = 0
	require.ErrorIs(t, r.prepareFenceSeed(t.Context(), msg), nodescheduler.ErrDelay)
	meta.State = streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED
	require.NoError(t, r.prepareFenceSeed(t.Context(), msg))
	// The retained fence ACK can outlive both the collection's final local
	// tombstone and its recovery module. An unavailable catalog cannot supply
	// that proof, even if its cached value is also empty.
	meta = nil
	module = nil
	readErr = context.DeadlineExceeded
	require.ErrorIs(t, r.prepareFenceSeed(t.Context(), msg), readErr)
	readErr = nil
	require.NoError(t, r.prepareFenceSeed(t.Context(), msg))
	require.Equal(t, 2, attempts)
}

func TestSplitFenceCheckpointRedeliveredAfterRestartWithPersistedSourceBase(t *testing.T) {
	const source = "test-pchannel_1v0"
	const tick = uint64(150)
	ctx := t.Context()
	store := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	future := syncutil.NewFuture[types.MixCoordClient]()
	future.Set(&mixcoordclient.Client{})
	resource.InitForTest(t, resource.OptMixCoordClient(future), resource.OptChunkManager(store))
	fence := message.NewFenceSplitMessageBuilderV2().WithVChannel(source).WithHeader(&message.FenceSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: source, TargetVchannels: []string{"a", "b"}}).WithBody(&message.FenceSplitMessageBody{}).MustBuildMutable().WithTimeTick(tick).WithLastConfirmed(rmq.NewRmqID(40)).IntoImmutableMessage(rmq.NewRmqID(50))
	meta := newRecoveryTestVChannelMeta(source, 1)
	meta.CheckpointTimeTick = tick
	meta.TransformMaterializedTimeTick = tick
	meta.Split = &streamingpb.VChannelSplitState{SplitTaskId: 2, SourceVchannel: source, TargetVchannels: []string{"a", "b"}, State: etcdpb.ShardState_ShardFenced, FenceTimeTick: tick}
	catalog := mock_metastore.NewMockStreamingNodeCataLog(t)
	catalog.EXPECT().GetVChannelBase(mock.Anything, "test-pchannel", source).Return(meta, nil)
	newOwner := func(cp *utility.WALCheckpoint) *recoveryStorageImpl {
		r := newTestRecoveryStorage(t, cp)
		manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
			PChannel: r.channel.Name, VChannelMetas: map[string]*streamingpb.VChannelMeta{source: proto.Clone(meta).(*streamingpb.VChannelMeta)},
			Logger: mlog.With(), Runtime: moduleapi.Runtime{Notifier: r, Scheduler: r.taskScheduler},
		})
		require.NoError(t, err)
		r.vchannelManager = manager
		t.Cleanup(manager.Close)
		r.writerCatalog = catalog
		r.summaryManager = walsummary.NewManager(walsummary.ManagerConfig{})
		r.summaryManager.InitLastAcked(tick)
		r.SetLogger(mlog.With())
		return r
	}
	calls := make(chan *datapb.UpdateChannelCheckpointRequest, 8)
	var available atomic.Bool
	rpc := mockey.Mock((*mixcoordclient.Client).UpdateChannelCheckpoint).To(func(_ *mixcoordclient.Client, _ context.Context, req *datapb.UpdateChannelCheckpointRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
		select {
		case calls <- req:
		default:
		}
		if !available.Load() {
			return nil, context.DeadlineExceeded
		}
		return merr.Success(), nil
	}).Build()
	defer rpc.UnPatch()
	checkRequest := func() {
		select {
		case req := <-calls:
			require.EqualValues(t, 2, req.GetSplitTaskId())
			require.True(t, proto.Equal(utility.NewMessagePosition(fence, source), req.GetPosition()))
		case <-time.After(8 * time.Second):
			t.Fatal("source fence checkpoint report was not attempted")
		}
	}
	cp := &utility.WALCheckpoint{MessageID: rmq.NewRmqID(10), TimeTick: 100}
	old := newOwner(cp)
	old.observeMessage(ctx, fence)
	checkRequest()
	seed, err := splitseed.Read(ctx, store, 1, 2)
	require.NoError(t, err)
	require.Equal(t, tick, seed.FenceTimeTick)
	// The source base and seed are durable, but the checkpoint captured for
	// publication cannot pass the still-unacknowledged raw fence.
	require.Nil(t, old.consumeDirtySnapshot(), "an observed, unacknowledged fence cannot advance the persistable checkpoint")
	onDisk := old.GetCheckpoint(ctx)
	require.Equal(t, cp.TimeTick, onDisk.TimeTick)
	require.True(t, onDisk.MessageID.EQ(cp.MessageID))
	old.broadcastAck.Close()
	old.taskScheduler.Close()
	old.metrics.Close()
	for len(calls) > 0 {
		<-calls
	}
	available.Store(true)
	restarted := newOwner(onDisk)
	defer restarted.metrics.Close()
	defer restarted.taskScheduler.Close()
	defer restarted.broadcastAck.Close()
	barrier := message.NewRecoveryBarrierMessageBuilderV2().WithAllVChannel().WithHeader(&message.RecoveryBarrierMessageHeader{}).WithBody(&message.RecoveryBarrierMessageBody{}).MustBuildMutable().WithTimeTick(tick + 1).WithLastConfirmed(rmq.NewRmqID(50)).IntoImmutableMessage(rmq.NewRmqID(51))
	stream := &blockingRecoveryStream{ch: make(chan message.ImmutableMessage, 2), closed: make(chan struct{})}
	defer stream.Close()
	stream.ch <- fence
	stream.ch <- barrier
	_, err = restarted.runBoundedRecovery(ctx, &recordingRecoveryStreamBuilder{stream: stream}, barrier)
	require.NoError(t, err)
	checkRequest()
	require.Eventually(t, func() bool { return restarted.ackTracker.CompletedPoint().TimeTick >= tick }, 3*time.Second, time.Millisecond)
}
