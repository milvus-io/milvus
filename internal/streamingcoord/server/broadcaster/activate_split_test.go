//go:build test

package broadcaster

import (
	"context"
	"slices"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

type recordedAppend struct {
	vchannel       string
	switchTimeTick uint64
	barrierTick    uint64
}

type orderedActivateWAL struct {
	streaming.WALAccesser
	batches   [][]recordedAppend
	respondFn func(msg message.MutableMessage) types.AppendResponse
}

func (w *orderedActivateWAL) AppendMessages(_ context.Context, msgs ...message.MutableMessage) types.AppendResponses {
	batch := make([]recordedAppend, 0, len(msgs))
	resps := types.NewAppendResponseN(len(msgs))
	for i, msg := range msgs {
		h := message.MustAsMutableSwitchShardSplitMessageV2(msg).Header()
		batch = append(batch, recordedAppend{
			vchannel:       msg.VChannel(),
			switchTimeTick: h.GetSwitchTimeTick(),
			barrierTick:    msg.BarrierTimeTick(),
		})
		resps.Responses[i] = w.respondFn(msg)
	}
	w.batches = append(w.batches, batch)
	return resps
}

func newSwitchShardSplitBroadcastMessage(src string, targets []string, control string) message.BroadcastMutableMessage {
	vchannels := append([]string{src}, targets...)
	if control != "" {
		vchannels = append(vchannels, control)
	}
	return message.NewSwitchShardSplitMessageBuilderV2().
		WithBroadcast(vchannels, message.OptBuildBroadcastAckMode(message.BroadcastAckModeBarrier)).
		WithHeader(&message.SwitchShardSplitMessageHeader{
			CollectionId:    10,
			SplitTaskId:     42,
			SourceVchannel:  src,
			TargetVchannels: targets,
		}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		MustBuildBroadcast().
		WithBroadcastID(100)
}

func TestOrderedSwitchShardSplitTwoStageDeliveryAndRetry(t *testing.T) {
	const (
		src     = "p0_10v0"
		t1      = "p1_10v1"
		t2      = "p2_10v2"
		control = "p0_control"
	)
	msg := newSwitchShardSplitBroadcastMessage(src, []string{t1, t2}, control)
	protoTask := createNewWaitAckBroadcastTaskFromMessage(
		msg,
		streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING,
		[]byte{0x00, 0x00, 0x00, 0x00},
	)
	task := newBroadcastTaskFromProto(protoTask, newBroadcasterMetrics(), newAckCallbackScheduler(mlog.With()))
	task.SetLogger(mlog.With())

	failSourceOnce := true
	failTarget2Once := true
	wal := &orderedActivateWAL{
		respondFn: func(m message.MutableMessage) types.AppendResponse {
			switch m.VChannel() {
			case src:
				if failSourceOnce {
					failSourceOnce = false
					return types.AppendResponse{Error: errors.New("transient source error")}
				}
				return types.AppendResponse{AppendResult: &types.AppendResult{
					MessageID: walimplstest.NewTestMessageID(1),
					TimeTick:  500,
				}}
			case t2:
				if failTarget2Once {
					failTarget2Once = false
					return types.AppendResponse{Error: errors.New("seed not yet ready")}
				}
				return types.AppendResponse{AppendResult: &types.AppendResult{
					MessageID: walimplstest.NewTestMessageID(3),
					TimeTick:  505,
				}}
			default:
				return types.AppendResponse{AppendResult: &types.AppendResult{
					MessageID: walimplstest.NewTestMessageID(2),
					TimeTick:  502,
				}}
			}
		},
	}
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(wal)
	defer streaming.SetWALForTest(oldWAL)

	pending := newPendingBroadcastTask(task)

	// Attempt 1: Stage 1 (source) fails -> Stage 2 must NOT be dispatched.
	err := pending.Execute(context.Background())
	require.ErrorIs(t, err, errBroadcastTaskIsNotDone)
	require.Len(t, wal.batches, 1)
	require.Equal(t, []recordedAppend{{vchannel: src, switchTimeTick: 0, barrierTick: 0}}, wal.batches[0])

	// Attempt 2: Stage 1 succeeds with T_switch=500, Stage 2 dispatches t1, t2, control with SwitchTimeTick=500 and _btt=500;
	// t2 fails once and stays pending.
	err = pending.Execute(context.Background())
	require.ErrorIs(t, err, errBroadcastTaskIsNotDone)
	require.Len(t, wal.batches, 3)
	require.Equal(t, []recordedAppend{{vchannel: src, switchTimeTick: 0, barrierTick: 0}}, wal.batches[1])
	require.ElementsMatch(t, []recordedAppend{
		{vchannel: t1, switchTimeTick: 500, barrierTick: 500},
		{vchannel: t2, switchTimeTick: 500, barrierTick: 500},
		{vchannel: control, switchTimeTick: 500, barrierTick: 500},
	}, wal.batches[2])

	// Attempt 3: Only t2 is retried, preserving SwitchTimeTick=500 and _btt=500.
	err = pending.Execute(context.Background())
	require.NoError(t, err)
	require.Len(t, wal.batches, 4)
	require.Equal(t, []recordedAppend{{vchannel: t2, switchTimeTick: 500, barrierTick: 500}}, wal.batches[3])
}

func TestOrderedSwitchShardSplitRecoversSwitchTickFromPersistedAck(t *testing.T) {
	const (
		src = "p0_10v0"
		t1  = "p1_10v1"
		t2  = "p2_10v2"
	)
	msg := newSwitchShardSplitBroadcastMessage(src, []string{t1, t2}, "")
	vchannels := msg.BroadcastHeader().VChannels
	srcIdx := slices.Index(vchannels, src)
	require.NotEqual(t, -1, srcIdx)
	bitmap := make([]byte, len(vchannels))
	bitmap[srcIdx] = 0x01 // src already acked before coordinator restart
	protoTask := createNewWaitAckBroadcastTaskFromMessage(
		msg,
		streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING,
		bitmap,
	)
	protoTask.AckedCheckpoints = make([]*streamingpb.AckedCheckpoint, len(vchannels))
	protoTask.AckedCheckpoints[srcIdx] = &streamingpb.AckedCheckpoint{TimeTick: 777}
	task := newBroadcastTaskFromProto(protoTask, newBroadcasterMetrics(), newAckCallbackScheduler(mlog.With()))
	task.SetLogger(mlog.With())
	require.EqualValues(t, 777, task.AckedTimeTick(src))
	require.Zero(t, task.AckedTimeTick(t1))
	require.Zero(t, task.AckedTimeTick("unknown"))

	wal := &orderedActivateWAL{
		respondFn: func(m message.MutableMessage) types.AppendResponse {
			return types.AppendResponse{AppendResult: &types.AppendResult{
				MessageID: walimplstest.NewTestMessageID(10),
				TimeTick:  800,
			}}
		},
	}
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(wal)
	defer streaming.SetWALForTest(oldWAL)

	pending := newPendingBroadcastTask(task)
	err := pending.Execute(context.Background())
	require.NoError(t, err)
	require.Len(t, wal.batches, 1)
	require.ElementsMatch(t, []recordedAppend{
		{vchannel: t1, switchTimeTick: 777, barrierTick: 777},
		{vchannel: t2, switchTimeTick: 777, barrierTick: 777},
	}, wal.batches[0])
}

func TestOrderedSwitchShardSplitEdgeCases(t *testing.T) {
	const (
		src = "p0_10v0"
		t1  = "p1_10v1"
		t2  = "p2_10v2"
	)
	// Missing persisted switch timetick on already-acked source keeps task pending.
	msg := newSwitchShardSplitBroadcastMessage(src, []string{t1, t2}, "")
	vchannels := msg.BroadcastHeader().VChannels
	srcIdx := slices.Index(vchannels, src)
	bitmap := make([]byte, len(vchannels))
	bitmap[srcIdx] = 0x01
	protoTask := createNewWaitAckBroadcastTaskFromMessage(msg, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, bitmap)
	protoTask.AckedCheckpoints[srcIdx] = nil
	task := newBroadcastTaskFromProto(protoTask, newBroadcasterMetrics(), newAckCallbackScheduler(mlog.With()))
	task.SetLogger(mlog.With())
	require.Zero(t, task.AckedTimeTick(src))
	require.ErrorIs(t, newPendingBroadcastTask(task).Execute(context.Background()), errBroadcastTaskIsNotDone)

	// Stage 1 only (all Stage 2 already acked) finishes cleanly after appending source.
	bitmap2 := make([]byte, len(vchannels))
	for i := range vchannels {
		if i != srcIdx {
			bitmap2[i] = 0x01
		}
	}
	protoTask2 := createNewWaitAckBroadcastTaskFromMessage(msg, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, bitmap2)
	task2 := newBroadcastTaskFromProto(protoTask2, newBroadcasterMetrics(), newAckCallbackScheduler(mlog.With()))
	task2.SetLogger(mlog.With())
	wal := &orderedActivateWAL{
		respondFn: func(m message.MutableMessage) types.AppendResponse {
			return types.AppendResponse{AppendResult: &types.AppendResult{
				MessageID: walimplstest.NewTestMessageID(11),
				TimeTick:  900,
			}}
		},
	}
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(wal)
	defer streaming.SetWALForTest(oldWAL)
	require.NoError(t, newPendingBroadcastTask(task2).Execute(context.Background()))
	require.Len(t, wal.batches, 1)
	require.Equal(t, []recordedAppend{{vchannel: src, switchTimeTick: 0, barrierTick: 0}}, wal.batches[0])
}

func TestOrderedSwitchShardSplitSourceRedeliveryPreservesOriginalSwitchTick(t *testing.T) {
	const (
		src = "p0_10v0"
		t1  = "p1_10v1"
		t2  = "p2_10v2"
	)
	extra500, err := anypb.New(wrapperspb.UInt64(500))
	require.NoError(t, err)

	t.Run("in-process lost-response redelivery uses authoritative Extra tick 500 instead of 520", func(t *testing.T) {
		msg := newSwitchShardSplitBroadcastMessage(src, []string{t1, t2}, "")
		protoTask := createNewWaitAckBroadcastTaskFromMessage(msg, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, []byte{0, 0, 0})
		task := newBroadcastTaskFromProto(protoTask, newBroadcasterMetrics(), newAckCallbackScheduler(mlog.With()))
		task.SetLogger(mlog.With())

		wal := &orderedActivateWAL{
			respondFn: func(m message.MutableMessage) types.AppendResponse {
				if m.VChannel() == src {
					// Redelivered source append got WAL TimeTick 520, while Extra reports durable T_switch=500.
					return types.AppendResponse{AppendResult: &types.AppendResult{
						MessageID: walimplstest.NewTestMessageID(2),
						TimeTick:  520,
						Extra:     extra500,
					}}
				}
				return types.AppendResponse{AppendResult: &types.AppendResult{
					MessageID: walimplstest.NewTestMessageID(3),
					TimeTick:  525,
				}}
			},
		}
		oldWAL := streaming.WAL()
		streaming.SetWALForTest(wal)
		defer streaming.SetWALForTest(oldWAL)

		require.NoError(t, newPendingBroadcastTask(task).Execute(context.Background()))
		require.Len(t, wal.batches, 2)
		require.ElementsMatch(t, []recordedAppend{
			{vchannel: t1, switchTimeTick: 500, barrierTick: 500},
			{vchannel: t2, switchTimeTick: 500, barrierTick: 500},
		}, wal.batches[1])
	})

	t.Run("coordinator restart after redelivered source ack uses persisted VChannelBase switch tick 500", func(t *testing.T) {
		snCatalog := mock_metastore.NewMockStreamingNodeCataLog(t)
		snCatalog.EXPECT().GetVChannelBase(mock.Anything, "p0", src).Return(&streamingpb.VChannelMeta{
			Vchannel: src,
			State:    streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED,
			Split: &streamingpb.VChannelSplitState{
				SplitTaskId:     42,
				SourceVchannel:  src,
				TargetVchannels: []string{t1, t2},
				SwitchTimeTick:  500,
			},
		}, nil).Once()
		resource.InitForTest(resource.OptStreamingNodeCatalog(snCatalog))

		msg := newSwitchShardSplitBroadcastMessage(src, []string{t1, t2}, "")
		vchannels := msg.BroadcastHeader().VChannels
		srcIdx := slices.Index(vchannels, src)
		bitmap := make([]byte, len(vchannels))
		bitmap[srcIdx] = 0x01
		protoTask := createNewWaitAckBroadcastTaskFromMessage(msg, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, bitmap)
		protoTask.AckedCheckpoints = make([]*streamingpb.AckedCheckpoint, len(vchannels))
		// Redelivered message at 520 was acked before restart, while durable source T_switch is 500.
		protoTask.AckedCheckpoints[srcIdx] = &streamingpb.AckedCheckpoint{TimeTick: 520}
		task := newBroadcastTaskFromProto(protoTask, newBroadcasterMetrics(), newAckCallbackScheduler(mlog.With()))
		task.SetLogger(mlog.With())

		wal := &orderedActivateWAL{
			respondFn: func(m message.MutableMessage) types.AppendResponse {
				return types.AppendResponse{AppendResult: &types.AppendResult{
					MessageID: walimplstest.NewTestMessageID(10),
					TimeTick:  530,
				}}
			},
		}
		oldWAL := streaming.WAL()
		streaming.SetWALForTest(wal)
		defer streaming.SetWALForTest(oldWAL)

		require.NoError(t, newPendingBroadcastTask(task).Execute(context.Background()))
		require.Len(t, wal.batches, 1)
		require.ElementsMatch(t, []recordedAppend{
			{vchannel: t1, switchTimeTick: 500, barrierTick: 500},
			{vchannel: t2, switchTimeTick: 500, barrierTick: 500},
		}, wal.batches[0])
	})
}

func TestBroadcastTaskProtoCloneZeroAckedCheckpointDoesNotMarkUnackedChannels(t *testing.T) {
	control := "p0" + funcutil.ControlChannelSuffix
	const (
		src = "p0_10v0"
		t1  = "p1_10v1"
		t2  = "p2_10v2"
	)
	msg := newSwitchShardSplitBroadcastMessage(src, []string{t1, t2}, control)
	task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), newAckCallbackScheduler(mlog.With()))
	task.SetLogger(mlog.With())

	// Acking only Stage 1 source runs copyAndSetAckedCheckpoints -> proto.Clone(b.task),
	// which materializes zero-valued &AckedCheckpoint{TimeTick: 0} pointers for unacked slots.
	srcAck := task.getImmutableMessageFromVChannel(src, &types.AppendResult{
		MessageID:              walimplstest.NewTestMessageID(1),
		LastConfirmedMessageID: walimplstest.NewTestMessageID(1),
		TimeTick:               500,
	})
	task.mu.Lock()
	task.copyAndSetAckedCheckpoints(ackedMessage{msg: srcAck})
	cloned := proto.Clone(task.task).(*streamingpb.BroadcastTask)
	task.task = cloned
	task.mu.Unlock()

	for i, vc := range task.Header().VChannels {
		if vc != src {
			require.NotNil(t, task.task.AckedCheckpoints[i], "proto.Clone materializes non-nil zero-valued AckedCheckpoint")
			require.Zero(t, task.task.AckedCheckpoints[i].GetTimeTick())
		}
	}
	require.False(t, task.isControlChannelAcked())
	require.Zero(t, task.ControlChannelTimeTick())
	pending := task.PendingBroadcastMessages()
	var pendingVCs []string
	for _, m := range pending {
		pendingVCs = append(pendingVCs, m.VChannel())
	}
	require.ElementsMatch(t, []string{t1, t2, control}, pendingVCs)
}
