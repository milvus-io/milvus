package recovery

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitseed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	streamingtypes "github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

func TestSplitSwitchSeedRequiresPersistedMetaAndSummary(t *testing.T) {
	resource.InitForTest(t)
	const switchTick uint64 = 150
	source := "p_1v0"
	msg := message.NewActivateSplitMessageBuilderV2().WithVChannel(source).
		WithHeader(&message.ActivateSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: source, TargetVchannels: []string{"a", "b"}, SwitchTimeTick: switchTick}).
		WithBody(&message.ActivateSplitMessageBody{}).MustBuildMutable().
		WithTimeTick(switchTick).WithLastConfirmed(rmq.NewRmqID(40)).IntoImmutableMessage(rmq.NewRmqID(50))
	catalog := mock_metastore.NewMockStreamingNodeCataLog(t)
	meta := &streamingpb.VChannelMeta{Vchannel: source, State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, Split: &streamingpb.VChannelSplitState{SplitTaskId: 2}}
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
	module = &vchannel.VChannelRecoveryModule{}
	export := mockey.Mock(splitseed.Export).Return(context.DeadlineExceeded).Build()
	defer export.UnPatch()

	r := &recoveryStorageImpl{writerCatalog: catalog, vchannelManager: manager, channel: streamingtypes.PChannelInfo{Name: "p"}, persistNotifier: make(chan struct{}, 1)}
	// Wait until VChannelMeta persists SwitchTimeTick.
	require.ErrorIs(t, r.prepareSwitchSeed(t.Context(), msg), nodescheduler.ErrDelay)
	meta.Split.SwitchTimeTick = switchTick
	// Seed export error propagates for retry.
	require.ErrorIs(t, r.prepareSwitchSeed(t.Context(), msg), context.DeadlineExceeded)
	export.Return(nil)
	require.NoError(t, r.prepareSwitchSeed(t.Context(), msg))
	// A retried append cannot replace an earlier SwitchTimeTick.
	meta.Split.SwitchTimeTick = switchTick - 1
	require.NoError(t, r.prepareSwitchSeed(t.Context(), msg))
	// Tombstoned vchannel short-circuits cleanly.
	meta.Split.SwitchTimeTick = 0
	meta.State = streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED
	require.NoError(t, r.prepareSwitchSeed(t.Context(), msg))
	// Missing meta + nil module short-circuits only when catalog succeeds.
	meta = nil
	module = nil
	readErr = context.DeadlineExceeded
	require.ErrorIs(t, r.prepareSwitchSeed(t.Context(), msg), readErr)
	readErr = nil
	require.NoError(t, r.prepareSwitchSeed(t.Context(), msg))
}

func TestSplitSwitchSeedRedeliveredAfterRestartWithPersistedSourceBase(t *testing.T) {
	const source = "test-pchannel_1v0"
	const tick = uint64(150)
	ctx := t.Context()
	store := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	resource.InitForTest(t, resource.OptChunkManager(store))
	activate := message.NewActivateSplitMessageBuilderV2().WithVChannel(source).
		WithHeader(&message.ActivateSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: source, TargetVchannels: []string{"a", "b"}, SwitchTimeTick: tick}).
		WithBody(&message.ActivateSplitMessageBody{}).MustBuildMutable().
		WithTimeTick(tick).WithLastConfirmed(rmq.NewRmqID(40)).IntoImmutableMessage(rmq.NewRmqID(50))
	meta := newRecoveryTestVChannelMeta(source, 1)
	meta.CheckpointTimeTick = tick
	meta.Split = &streamingpb.VChannelSplitState{SplitTaskId: 2, SourceVchannel: source, TargetVchannels: []string{"a", "b"}, State: etcdpb.ShardState_ShardFenced, SwitchTimeTick: tick, ActivateTimeTick: tick}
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
	cp := &utility.WALCheckpoint{MessageID: rmq.NewRmqID(10), TimeTick: 100}
	owner := newOwner(cp)
	defer owner.metrics.Close()
	defer owner.taskScheduler.Close()
	defer owner.broadcastAck.Close()
	owner.observeMessage(ctx, activate)
	require.Eventually(t, func() bool {
		seed, err := splitseed.Read(ctx, store, 1, 2)
		return err == nil && seed.SwitchTimeTick == tick
	}, 3*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		return owner.ackTracker.CompletedPoint().TimeTick >= tick
	}, 3*time.Second, 10*time.Millisecond)
}
