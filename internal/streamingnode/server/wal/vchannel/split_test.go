package vchannel

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

type splitEvents chan wal.TransformLogStreamEvent

func (h splitEvents) Handle(event wal.TransformLogStreamEvent) { h <- event }
func (splitEvents) Close()                                     {}

func TestPreparedTargetAcceptsTransformSubscription(t *testing.T) {
	const target = "p_1v4"
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	manager, err := NewPChannelRecoveryManager(PChannelManagerConfig{PChannel: "p", SummaryManager: summary})
	require.NoError(t, err)
	defer manager.Close()
	id := walimplstest.NewTestMessageID(20)
	raw := message.NewPrepareSplitMessageBuilderV2().WithVChannel(target).WithHeader(&message.PrepareSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: "source_1v1", TargetVchannels: []string{target, "q_1v5"}}).WithBody(&message.PrepareSplitMessageBody{Schema: &schemapb.CollectionSchema{Name: "c"}, PartitionIds: []int64{1}}).MustBuildMutable().WithLastConfirmed(id).WithTimeTick(20).IntoImmutableMessage(id)
	summary.ObserveMessage(t.Context(), raw)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	owner := tracker.Track(raw)
	ref := owner.Clone()
	manager.ObserveMessage(t.Context(), ref)
	ref.Release()
	owner.Release()
	got := manager.RecoverySnapshot().VChannels[target]
	require.Equal(t, etcdpb.ShardState_ShardPreparingTarget, got.Split.State)
	require.Equal(t, "c", got.Schema.Name)
	require.True(t, manager.Module(target).IsPreparingSplitTarget())
	recovered, err := NewPChannelRecoveryManager(PChannelManagerConfig{PChannel: "p", VChannelMetas: map[string]*streamingpb.VChannelMeta{target: manager.Module(target).vchannelView.AssignmentMeta()}})
	require.NoError(t, err)
	defer recovered.Close()
	require.True(t, recovered.Module(target).IsPreparingSplitTarget())
	stream, err := manager.AcquireStream(t.Context(), "p")
	require.NoError(t, err)
	defer stream.Close()
	h := make(splitEvents, 10)
	sub, err := stream.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{VChannel: target, StartAfterTimeTick: 20, Handler: h})
	require.NoError(t, err)
	defer sub.Close()
	select {
	case event := <-h:
		require.NotNil(t, event.SyncUp)
		require.GreaterOrEqual(t, event.SyncUp.TimeTick, uint64(20))
	case <-time.After(time.Second):
		t.Fatal("prepared target subscription did not sync")
	}
}

func TestRetiredSourceRecoveryKeepsOnlyFence(t *testing.T) {
	const vc = "p_1v0"
	meta := &streamingpb.VChannelMeta{Vchannel: vc, State: streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED, CheckpointTimeTick: 40, CollectionInfo: &streamingpb.CollectionInfoOfVChannel{CollectionId: 1}, Split: &streamingpb.VChannelSplitState{SplitTaskId: 5, SourceVchannel: vc, State: etcdpb.ShardState_ShardRetired, FenceTimeTick: 20, ActivateTimeTick: 30}}
	manager, err := NewPChannelRecoveryManager(PChannelManagerConfig{PChannel: "p", VChannelMetas: map[string]*streamingpb.VChannelMeta{vc: meta}})
	require.NoError(t, err)
	defer manager.Close()
	require.Nil(t, manager.Module(vc))
	state := manager.RecoverySnapshot().VChannels[vc]
	require.EqualValues(t, 5, state.Split.SplitTaskId)
	require.Nil(t, state.Schema)
}

func TestSplitPreflushCapturesOwnerBatchOncePerRound(t *testing.T) {
	const vc = "p_1v0"
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	meta := &streamingpb.VChannelMeta{Vchannel: vc, State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, CollectionInfo: &streamingpb.CollectionInfoOfVChannel{CollectionId: 10}, Split: &streamingpb.VChannelSplitState{SplitTaskId: 21, State: etcdpb.ShardState_ShardPreparingSplit, SourceVchannel: vc}}
	manager, err := NewPChannelRecoveryManager(PChannelManagerConfig{PChannel: "p", VChannelMetas: map[string]*streamingpb.VChannelMeta{vc: meta}, SummaryManager: summary})
	require.NoError(t, err)
	defer manager.Close()
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	observe := func(round uint32, task int64, tick uint64, ids []int64) {
		id := walimplstest.NewTestMessageID(int64(tick))
		msg := message.NewManualFlushMessageBuilderV2().WithVChannel(vc).WithHeader(&message.ManualFlushMessageHeader{CollectionId: 10, SplitTaskId: task, SplitPreflushRound: round, SegmentIds: ids}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable().WithTimeTick(tick).WithLastConfirmed(id).IntoImmutableMessage(id)
		owner := tracker.Track(msg)
		ref := owner.Clone()
		manager.ObserveMessage(t.Context(), ref)
		ref.Release()
		owner.Release()
	}
	observe(1, 21, 30, []int64{4, 5})
	captured := manager.Module(vc).vchannelView.AssignmentMeta()
	require.EqualValues(t, 30, captured.GetSplit().GetPreflush().GetTimeTick())
	require.Equal(t, []int64{4, 5}, captured.GetSplit().GetPreflush().GetSealedSegmentIds())
	observe(1, 21, 35, []int64{6})
	observe(2, 22, 38, []int64{7})
	observe(0, 0, 39, nil)
	require.Equal(t, captured.GetSplit().GetPreflush(), manager.Module(vc).vchannelView.AssignmentMeta().GetSplit().GetPreflush())
	observe(2, 21, 40, []int64{8})
	got := manager.Module(vc).vchannelView.AssignmentMeta().GetSplit().GetPreflush()
	require.EqualValues(t, 40, got.GetTimeTick())
	require.Equal(t, []int64{8}, got.GetSealedSegmentIds())
	require.EqualValues(t, 30, captured.GetSplit().GetPreflush().GetTimeTick())
}
