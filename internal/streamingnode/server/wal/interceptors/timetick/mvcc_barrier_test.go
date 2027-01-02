package timetick

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/mock_wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/ack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func TestMVCCBarrierSyncPersistenceAndDelivery(t *testing.T) {
	resource.InitForTest(t)
	defer resource.Resource().TimeTickInspector().Close()
	for _, tc := range []struct {
		name      string
		replicaID int64
		busy      bool
		force     bool
	}{
		{name: "idle"},
		{name: "pending-data", busy: true},
		{name: "replica-idle", replicaID: 7},
		{name: "replica-pending-data", replicaID: 7, busy: true},
		{name: "replica-forced", replicaID: 7, force: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockey.PatchConvey("barrier uses existing ACK batch persistence policy", t, func() {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				ts, err := resource.Resource().TSOAllocator().Allocate(ctx)
				require.NoError(t, err)
				id := walimplstest.NewTestMessageID(1)
				initial := NewTimeTickMsg(ts, id, 0, true).IntoImmutableMessage(id)
				buffer := wab.NewWriteAheadBuffer("barrier", resource.Resource().Logger(), 4096, time.Minute, initial)
				defer buffer.Close()
				future := syncutil.NewFuture[wal.WAL]()
				mockWAL := &mock_wal.MockWAL{}
				future.Set(mockWAL)
				manager := mvcc.NewMVCCManager(ts)
				manager.ApplyRecoveryBarrier("v", ts)
				op := newTimeTickSyncOperator(&interceptors.InterceptorBuildParam{
					MVCCManager:            manager,
					ChannelInfo:            types.PChannelInfo{Name: "barrier", Term: 1, WALReplicaID: tc.replicaID},
					WAL:                    future,
					LastTimeTickMessage:    initial,
					LastConfirmedMessageID: id,
					WriteAheadBuffer:       buffer,
				})
				defer op.Close()
				growing := ts
				if tc.busy {
					acker, err := op.AckManager().Allocate(ctx)
					require.NoError(t, err)
					growing = acker.Timestamp()
					msg := message.NewInsertMessageBuilderV1().
						WithHeader(&message.InsertMessageHeader{}).
						WithBody(&msgpb.InsertRequest{}).
						WithVChannel("v").MustBuildMutable().
						WithTimeTick(growing).WithLastConfirmed(id).
						IntoImmutableMessage(walimplstest.NewTestMessageID(2))
					acker.Ack(ack.OptImmutableMessage(msg))
				}
				target, err := resource.Resource().TSOAllocator().Allocate(ctx)
				require.NoError(t, err)
				channels := make([]string, 100)
				barriers := make(map[string]uint64, len(channels))
				channels[0] = "v"
				for i := 1; i < len(channels); i++ {
					channels[i] = fmt.Sprintf("v%03d%s", i, strings.Repeat("x", 100))
				}
				for _, channel := range channels {
					barriers[channel] = target
				}
				persist := tc.busy || tc.force
				kind := message.MessageTypeMVCCBarrier
				if tc.replicaID != 0 {
					kind = message.MessageTypeTimeTick
				}
				failed := true
				patch := mockey.Mock((*mock_wal.MockWAL).Append).To(func(_ *mock_wal.MockWAL, appendCtx context.Context, msg message.MutableMessage) (*types.AppendResult, error) {
					require.Equal(t, kind, msg.MessageType())
					require.Equal(t, persist, msg.IsPersisted())
					require.Equal(t, !persist, utility.GetNotPersisted(appendCtx) != nil)
					require.GreaterOrEqual(t, msg.TimeTick(), target)
					if tc.replicaID == 0 {
						require.Equal(t, channels, message.MustAsMutableMVCCBarrierMessageV2(msg).Header().GetVchannels())
					}
					if failed {
						return nil, context.DeadlineExceeded
					}
					return &types.AppendResult{MessageID: walimplstest.NewTestMessageID(3), TimeTick: msg.TimeTick()}, nil
				}).Build()
				published, err := op.SyncWithQueryBarriers(ctx, tc.force, barriers)
				require.Error(t, err)
				require.Empty(t, published)
				failed = false
				published, err = op.SyncWithQueryBarriers(ctx, tc.force, barriers)
				require.NoError(t, err)
				require.Len(t, published, len(channels), "one successful confirmation completes every pending scope")
				for _, channel := range channels {
					require.GreaterOrEqual(t, published[channel], target)
					require.Equal(t, published[channels[0]], published[channel])
				}
				require.Equal(t, 2, patch.Times())
				// Writer handoff samples the durable tick, even after an idle read.
				durable, err := buffer.PersistedTimeTick()
				require.NoError(t, err)
				if persist {
					require.Equal(t, published["v"], durable)
				} else {
					require.Equal(t, ts, durable)
				}
				reader, err := buffer.ReadFromExclusiveTimeTick(ctx, ts)
				require.NoError(t, err)
				msg, err := reader.Next(ctx)
				require.NoError(t, err)
				if tc.busy {
					require.Equal(t, message.MessageTypeInsert, msg.MessageType())
					msg, err = reader.Next(ctx)
					require.NoError(t, err)
				}
				require.Equal(t, kind, msg.MessageType())
				require.Equal(t, published[channels[0]], msg.TimeTick())
				require.Empty(t, msg.VChannel())
				snapshot, ready := manager.QueryMVCC().SnapshotAt("v", target)
				require.True(t, ready)
				if tc.replicaID == 0 {
					require.Equal(t, channels, message.MustAsImmutableMVCCBarrierMessageV2(msg).Header().GetVchannels())
					require.Equal(t, mvcc.QueryVChannelMVCC{GrowingTimetick: target, TransformingTimetick: target}, snapshot)
				} else {
					require.Equal(t, mvcc.QueryVChannelMVCC{GrowingTimetick: growing, TransformingTimetick: ts}, snapshot)
				}
			})
		})
	}
}

func TestRecoveryBarrierSyncBlockedPrefix(t *testing.T) {
	resource.InitForTest(t)
	defer resource.Resource().TimeTickInspector().Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	id := walimplstest.NewTestMessageID(1)
	initial := NewTimeTickMsg(1, id, 0, true).IntoImmutableMessage(id)
	buffer := wab.NewWriteAheadBuffer("recovery", resource.Resource().Logger(), 4096, time.Minute, initial)
	defer buffer.Close()
	future := syncutil.NewFuture[wal.WAL]()
	future.Set(&mock_wal.MockWAL{})
	cm := mvcc.NewMVCCManager(1)
	cm.ApplyRecoveryBarrier("v", 1)
	op := newTimeTickSyncOperator(&interceptors.InterceptorBuildParam{
		MVCCManager: cm, ChannelInfo: types.PChannelInfo{Name: "recovery", Term: 1, WALReplicaID: 1},
		WAL: future, LastTimeTickMessage: initial, LastConfirmedMessageID: id, WriteAheadBuffer: buffer,
	})
	defer op.Close()
	txnManager := txn.NewTxnManager(op.Channel(), nil)
	<-txnManager.RecoverDone()
	defer txnManager.Close()
	interceptor := &timeTickAppendInterceptor{operator: op, txnManager: txnManager, tombstones: utility.NewTxnTombstones()}
	patch := mockey.Mock((*mock_wal.MockWAL).Append).To(func(_ *mock_wal.MockWAL, ctx context.Context, msg message.MutableMessage) (*types.AppendResult, error) {
		require.Nil(t, utility.GetNotPersisted(ctx))
		require.True(t, msg.IsPersisted())
		require.Empty(t, msg.VChannel())
		require.Equal(t, message.MessageTypeRecoveryBarrier, msg.MessageType())
		before := msg.TimeTick()
		ctx = utility.WithExtraAppendResult(ctx, &utility.ExtraAppendResult{})
		msgID, err := interceptor.DoAppend(ctx, msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			return walimplstest.NewTestMessageID(2), nil
		})
		require.NoError(t, err)
		require.Equal(t, before, msg.TimeTick())
		return &types.AppendResult{MessageID: msgID, TimeTick: before}, nil
	}).Build()
	defer patch.UnPatch()
	_, published, err := op.SyncRecoveryBarrier(ctx, nil)
	require.NoError(t, err)
	require.True(t, published)
	first := cm.GetConfirmedTimeTick()
	require.Greater(t, first, uint64(1))
	pending, err := op.AckManager().Allocate(ctx)
	require.NoError(t, err)
	targets := map[string]uint64{"v": pending.Timestamp()}
	ticks, published, err := op.SyncRecoveryBarrier(ctx, targets)
	require.NoError(t, err)
	require.False(t, published)
	require.Empty(t, ticks)
	require.Equal(t, first, cm.GetConfirmedTimeTick())
	require.Equal(t, 1, patch.Times())
	pending.Ack(ack.OptSync())
	ticks, published, err = op.SyncRecoveryBarrier(ctx, targets)
	require.NoError(t, err)
	require.True(t, published)
	require.GreaterOrEqual(t, ticks["v"], targets["v"])
	require.Equal(t, ticks["v"], cm.GetConfirmedTimeTick())
	pair, ok := cm.QueryMVCC().Snapshot("v", ticks["v"])
	require.True(t, ok)
	require.Equal(t, ticks["v"], pair.GrowingTimetick)
	require.Equal(t, ticks["v"], pair.TransformingTimetick)
	reader, err := buffer.ReadFromExclusiveTimeTick(ctx, first)
	require.NoError(t, err)
	barrier, err := reader.Next(ctx)
	require.NoError(t, err)
	require.Equal(t, ticks["v"], barrier.TimeTick())
	require.Equal(t, message.MessageTypeRecoveryBarrier, barrier.MessageType())
}
