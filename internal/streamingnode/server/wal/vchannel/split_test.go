package vchannel

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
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
	raw := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(target).WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: "source_1v1", TargetVchannels: []string{target, "q_1v5"}}).WithBody(&message.PrepareShardSplitMessageBody{Schema: &schemapb.CollectionSchema{Name: "c"}, PartitionIds: []int64{1}}).MustBuildMutable().WithLastConfirmed(id).WithTimeTick(20).IntoImmutableMessage(id)
	summary.ObserveMessage(t.Context(), raw)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	owner := tracker.Track(raw)
	ref := owner.Clone()
	manager.ObserveMessage(t.Context(), ref)
	ref.Release()
	owner.Release()
	got := manager.RecoverySnapshot().VChannels[target]
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING, got.State)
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

func TestRetiredSourceRecoveryKeepsOnlySwitch(t *testing.T) {
	const vc = "p_1v0"
	meta := &streamingpb.VChannelMeta{Vchannel: vc, State: streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED, CheckpointTimeTick: 40, CollectionInfo: &streamingpb.CollectionInfoOfVChannel{CollectionId: 1}, Split: &streamingpb.VChannelSplitState{SplitTaskId: 5, SourceVchannel: vc, SwitchTimeTick: 20}}
	manager, err := NewPChannelRecoveryManager(PChannelManagerConfig{PChannel: "p", VChannelMetas: map[string]*streamingpb.VChannelMeta{vc: meta}})
	require.NoError(t, err)
	defer manager.Close()
	require.Nil(t, manager.Module(vc))
	state := manager.RecoverySnapshot().VChannels[vc]
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED, state.State)
	require.EqualValues(t, 5, state.Split.SplitTaskId)
	require.Nil(t, state.Schema)
}

func TestConsecutiveSplitsPreserveCheckpointTimeTickAndState(t *testing.T) {
	const t1 = "p_1v4"
	const t3 = "p_1v6"
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	manager, err := NewPChannelRecoveryManager(PChannelManagerConfig{PChannel: "p", SummaryManager: summary})
	require.NoError(t, err)
	defer manager.Close()
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	observe := func(raw message.ImmutableMessage) {
		summary.ObserveMessage(t.Context(), raw)
		owner := tracker.Track(raw)
		ref := owner.Clone()
		manager.ObserveMessage(t.Context(), ref)
		ref.Release()
		owner.Release()
	}

	// First split prepares T1 at tick 20 and switches at tick 30 (switch_time_tick=25).
	id20 := walimplstest.NewTestMessageID(20)
	observe(message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(t1).
		WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: "source_1v1", TargetVchannels: []string{t1, "q_1v5"}}).
		WithBody(&message.PrepareShardSplitMessageBody{Schema: &schemapb.CollectionSchema{Name: "c"}, PartitionIds: []int64{1}}).
		MustBuildMutable().WithLastConfirmed(id20).WithTimeTick(20).IntoImmutableMessage(id20))

	id30 := walimplstest.NewTestMessageID(30)
	observe(message.NewSwitchShardSplitMessageBuilderV2().WithVChannel(t1).
		WithHeader(&message.SwitchShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: "source_1v1", TargetVchannels: []string{t1, "q_1v5"}, SwitchTimeTick: 25}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		MustBuildMutable().WithLastConfirmed(id30).WithTimeTick(30).IntoImmutableMessage(id30))
	require.EqualValues(t, 30, manager.Module(t1).vchannelView.AssignmentMeta().GetCheckpointTimeTick())

	// Second split uses T1 as source at tick 50 and creates/activates T3 at ticks 51/60.
	id50 := walimplstest.NewTestMessageID(50)
	observe(message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(t1).
		WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 9, SourceVchannel: t1, TargetVchannels: []string{t3, "q_1v7"}}).
		WithBody(&message.PrepareShardSplitMessageBody{}).
		MustBuildMutable().WithLastConfirmed(id50).WithTimeTick(50).IntoImmutableMessage(id50))
	t1Meta := manager.Module(t1).vchannelView.AssignmentMeta()
	require.EqualValues(t, 50, t1Meta.GetCheckpointTimeTick())
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, t1Meta.GetState())

	id51 := walimplstest.NewTestMessageID(51)
	observe(message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(t3).
		WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 9, SourceVchannel: t1, TargetVchannels: []string{t3, "q_1v7"}}).
		WithBody(&message.PrepareShardSplitMessageBody{Schema: &schemapb.CollectionSchema{Name: "c"}, PartitionIds: []int64{1}}).
		MustBuildMutable().WithLastConfirmed(id51).WithTimeTick(51).IntoImmutableMessage(id51))
	id60 := walimplstest.NewTestMessageID(60)
	observe(message.NewSwitchShardSplitMessageBuilderV2().WithVChannel(t3).
		WithHeader(&message.SwitchShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 9, SourceVchannel: t1, TargetVchannels: []string{t3, "q_1v7"}, SwitchTimeTick: 55}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		MustBuildMutable().WithLastConfirmed(id60).WithTimeTick(60).IntoImmutableMessage(id60))
	require.EqualValues(t, 60, manager.Module(t3).vchannelView.AssignmentMeta().GetCheckpointTimeTick())

	recovered, err := NewPChannelRecoveryManager(PChannelManagerConfig{PChannel: "p", VChannelMetas: map[string]*streamingpb.VChannelMeta{t1: t1Meta}})
	require.NoError(t, err)
	defer recovered.Close()
	wpState, live := recovered.Module(t1).vchannelView.WritePathRecoveryState()
	require.True(t, live)
	require.EqualValues(t, 50, wpState.CheckpointTimeTick)
}

func TestObserveSplitAdmissionReplayParity(t *testing.T) {
	const (
		src = "p_1v0"
		t1  = "q_1v1"
		t2  = "r_1v2"
	)
	targets := []string{t1, t2}
	makePrepare := func(vc string, tick uint64) (message.ImmutableMessage, splitstate.Control) {
		id := walimplstest.NewTestMessageID(int64(tick))
		h := &message.PrepareShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 7, SourceVchannel: src, TargetVchannels: targets}
		msg := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(vc).WithHeader(h).
			WithBody(&message.PrepareShardSplitMessageBody{Schema: &schemapb.CollectionSchema{Name: "c"}, PartitionIds: []int64{1}}).
			MustBuildMutable().WithLastConfirmed(id).WithTimeTick(tick).IntoImmutableMessage(id)
		return msg, splitstate.Immutable(msg)
	}
	makeActivate := func(vc string, tick, switchTick uint64) (message.ImmutableMessage, splitstate.Control) {
		id := walimplstest.NewTestMessageID(int64(tick))
		h := &message.SwitchShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 7, SourceVchannel: src, TargetVchannels: targets, SwitchTimeTick: switchTick}
		msg := message.NewSwitchShardSplitMessageBuilderV2().WithVChannel(vc).WithHeader(h).
			WithBody(&message.SwitchShardSplitMessageBody{}).
			MustBuildMutable().WithLastConfirmed(id).WithTimeTick(tick).IntoImmutableMessage(id)
		return msg, splitstate.Immutable(msg)
	}
	makeRetire := func(tick uint64) (message.ImmutableMessage, splitstate.Control) {
		id := walimplstest.NewTestMessageID(int64(tick))
		h := &message.RetireSplitSourceMessageHeader{CollectionId: 1, SplitTaskId: 7, SourceVchannel: src}
		msg := message.NewRetireSplitSourceMessageBuilderV2().WithVChannel(src).WithHeader(h).
			WithBody(&message.RetireSplitSourceMessageBody{}).
			MustBuildMutable().WithLastConfirmed(id).WithTimeTick(tick).IntoImmutableMessage(id)
		return msg, splitstate.Immutable(msg)
	}

	type step struct {
		msg  message.ImmutableMessage
		ctrl splitstate.Control
	}
	stepOf := func(msg message.ImmutableMessage, ctrl splitstate.Control) step { return step{msg: msg, ctrl: ctrl} }

	sequences := []struct {
		name      string
		vc        string
		initTick  uint64
		steps     []step
		wantState streamingpb.VChannelState
	}{
		{
			name:     "source_full_cutover_and_retire",
			vc:       src,
			initTick: 10,
			steps: []step{
				stepOf(makePrepare(src, 20)),
				stepOf(makeActivate(src, 30, 30)),
				stepOf(makeRetire(50)),
			},
			wantState: streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED,
		},
		{
			name:     "target_prepare_then_activate",
			vc:       t1,
			initTick: 20,
			steps: []step{
				stepOf(makePrepare(t1, 20)),
				stepOf(makeActivate(t1, 40, 30)),
			},
			wantState: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
		},
	}

	for _, tc := range sequences {
		t.Run(tc.name, func(t *testing.T) {
			var admitted splitstate.State
			for _, st := range tc.steps {
				var err error
				admitted, err = st.ctrl.Next(st.msg.MessageType(), st.msg.VChannel(), st.msg.TimeTick(), admitted)
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantState, admitted.VChannelState)

			for prefix := 0; prefix <= len(tc.steps); prefix++ {
				base := NewVChannelViewFromMeta(&streamingpb.VChannelMeta{
					Vchannel:           tc.vc,
					State:              streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
					CheckpointTimeTick: tc.initTick,
					CollectionInfo:     &streamingpb.CollectionInfoOfVChannel{CollectionId: 1},
				})
				for i := 0; i < prefix; i++ {
					base.observeSplit(tc.steps[i].msg, tc.steps[i].ctrl)
					if base.IsClosing() {
						base.CompleteDrop(tc.steps[i].msg.TimeTick())
					}
				}
				persisted := base.AssignmentMeta()
				replayed := NewVChannelViewFromMeta(persisted)
				for _, st := range tc.steps {
					replayed.observeSplit(st.msg, st.ctrl)
					if replayed.IsClosing() {
						replayed.CompleteDrop(st.msg.TimeTick())
					}
				}
				require.Equal(t, tc.wantState, replayed.AssignmentMeta().GetState(), "prefix=%d", prefix)
			}
		})
	}

	t.Run("invalid_transition_logs_error_without_panic", func(t *testing.T) {
		view := NewVChannelViewFromMeta(&streamingpb.VChannelMeta{
			Vchannel:           src,
			State:              streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
			CheckpointTimeTick: 10,
			CollectionInfo:     &streamingpb.CollectionInfoOfVChannel{CollectionId: 1},
		})
		activateMsg, activateCtrl := makeActivate(src, 30, 30)
		require.NotPanics(t, func() {
			require.False(t, view.observeSplit(activateMsg, activateCtrl))
		})
		require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, view.AssignmentMeta().GetState())
		require.EqualValues(t, 10, view.AssignmentMeta().GetCheckpointTimeTick())
	})
}

func TestPendingDropFreezesTransformMaterializedTimeTickUntilComplete(t *testing.T) {
	const src = "p_1v0"
	targets := []string{"q_1v1", "r_1v2"}
	view := NewVChannelViewFromMeta(&streamingpb.VChannelMeta{
		Vchannel:           src,
		State:              streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING,
		CheckpointTimeTick: 10,
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
			CollectionId: 1,
			Partitions: []*streamingpb.PartitionInfoOfVChannel{
				{PartitionId: 100, State: streamingpb.PartitionState_PARTITION_STATE_NORMAL},
				{PartitionId: 101, State: streamingpb.PartitionState_PARTITION_STATE_NORMAL},
			},
		},
		Split: &streamingpb.VChannelSplitState{
			SplitTaskId:     7,
			SourceVchannel:  src,
			TargetVchannels: targets,
		},
	})

	// Simulate a pending partition drop before SwitchShardSplit + Transform materialization.
	dropID := walimplstest.NewTestMessageID(20)
	dropMsg := message.NewDropPartitionMessageBuilderV1().WithVChannel(src).
		WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1, PartitionId: 101}).
		WithBody(&message.DropPartitionRequest{}).
		MustBuildMutable().WithLastConfirmed(dropID).WithTimeTick(20).IntoImmutableMessage(dropID)
	require.True(t, view.ObserveDropPartitionMessageV1(message.MustAsImmutableDropPartitionMessageV1(dropMsg)))

	// Observe SwitchShardSplit and advance TransformMaterializedTimeTick past the drop tick.
	actID := walimplstest.NewTestMessageID(30)
	actHeader := &message.SwitchShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 7, SourceVchannel: src, TargetVchannels: targets, SwitchTimeTick: 30}
	actMsg := message.NewSwitchShardSplitMessageBuilderV2().WithVChannel(src).WithHeader(actHeader).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		MustBuildMutable().WithLastConfirmed(actID).WithTimeTick(30).IntoImmutableMessage(actID)
	require.False(t, view.observeSplit(actMsg, splitstate.Immutable(actMsg)))
	view.SetTransformMaterializedTimeTick(40)

	// While the partition drop at tick 20 is pending, stableMetaLocked pins the
	// published snapshot to pre-drop state: Split.SwitchTimeTick stays 0 AND
	// TransformMaterializedTimeTick is capped strictly below drop.timeTick (19).
	snap, _ := view.ConsumeDirtyAndGetSnapshot()
	require.NotNil(t, snap)
	require.Zero(t, snap.GetSplit().GetSwitchTimeTick())
	require.EqualValues(t, 19, snap.GetTransformMaterializedTimeTick())
	require.EqualValues(t, 40, view.MaterializedTimeTick(), "in-memory watermark still advances so CompleteDrop can join")
	view.MarkSnapshotPersisted(snap)

	// Once the pending drop completes, both SwitchTimeTick and the materialized
	// watermark publish together.
	view.CompleteDrop(20)
	snap, _ = view.ConsumeDirtyAndGetSnapshot()
	require.NotNil(t, snap)
	require.EqualValues(t, 30, snap.GetSplit().GetSwitchTimeTick())
	require.EqualValues(t, 40, snap.GetTransformMaterializedTimeTick())
}

func TestRetireSplitSourceCompletesDropAndPublishesSplittedState(t *testing.T) {
	const src = "p1_1v0"
	scheduler := &recordingVChannelScheduler{}
	module, err := NewModule(ModuleConfig{
		PChannel: "p1",
		VChannel: src,
		Runtime:  moduleapi.Runtime{Scheduler: scheduler},
		VChannelMeta: &streamingpb.VChannelMeta{
			Vchannel:                      src,
			State:                         streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED,
			CheckpointTimeTick:            30,
			TransformMaterializedTimeTick: 30,
			CollectionInfo:                &streamingpb.CollectionInfoOfVChannel{CollectionId: 1},
			Split: &streamingpb.VChannelSplitState{
				SplitTaskId:     7,
				SourceVchannel:  src,
				TargetVchannels: []string{"p2_1v1", "p3_1v2"},
				SwitchTimeTick:  30,
			},
		},
	})
	require.NoError(t, err)

	raw := message.NewRetireSplitSourceMessageBuilderV2().WithVChannel(src).
		WithHeader(&message.RetireSplitSourceMessageHeader{CollectionId: 1, SplitTaskId: 7, SourceVchannel: src}).
		WithBody(&message.RetireSplitSourceMessageBody{}).
		MustBuildMutable().WithTimeTick(45).WithLastConfirmed(walimplstest.NewTestMessageID(44)).IntoImmutableMessage(walimplstest.NewTestMessageID(45))
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	owner := tracker.Track(raw)
	dispatch := owner.Clone()
	observed, observeErr := module.ObserveMessage(context.Background(), dispatch)
	require.NoError(t, observeErr)
	require.True(t, observed)
	dispatch.Release()
	owner.Release()

	// While L0 materialization through 45 is pending, IsClosing() is true,
	// IsTombstoned() is false, and stable metadata stays fenced without releasing the WAL handle.
	require.True(t, module.vchannelView.IsClosing())
	require.False(t, module.vchannelView.IsTombstoned())
	require.Empty(t, module.ConsumeDirtySnapshots())
	require.Zero(t, tracker.CompletedPoint().TimeTick)
	require.Len(t, scheduler.tasks, 1)

	// Executing L0 materialization advances TransformMaterializedTimeTick,
	// completes the pending drop, releases the WAL handle, and publishes VCHANNEL_STATE_SPLITTED.
	require.NoError(t, scheduler.tasks[0].Execute(context.Background()))
	require.False(t, module.vchannelView.IsClosing())
	require.True(t, module.vchannelView.IsTombstoned())
	snapshots := module.ConsumeDirtySnapshots()
	require.Len(t, snapshots, 1)
	meta := snapshots[0].Payload().(*streamingpb.VChannelMeta)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED, meta.GetState())
	require.EqualValues(t, 7, meta.GetSplit().GetSplitTaskId())
	require.EqualValues(t, 45, meta.GetCheckpointTimeTick())
	require.EqualValues(t, 45, meta.GetTransformMaterializedTimeTick())
	require.EqualValues(t, 45, tracker.CompletedPoint().TimeTick)
}
