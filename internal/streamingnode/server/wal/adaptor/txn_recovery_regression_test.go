package adaptor

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/ack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// Uses actual durable test-WAL reads and the ordinary scanner. No reader shares
// the old TxnBuffer, which would hide a bad checkpoint that skips Begin.
func TestRecoveredTxnSurvivesFreshScannerAndSecondRecovery(t *testing.T) {
	resource.InitForTest(t)
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	ctx := context.Background()
	l := newRecoveryTestWAL(t)
	historical := appendRecoveryTestMessage(t, l, message.MessageTypeRecoveryBarrier, 1)
	begin := appendRecoveryTestMessage(t, l, message.MessageTypeBeginTxn, 2)
	body := appendRecoveryTestMessage(t, l, message.MessageTypeInsert, 3)
	appendRecoveryTestMessage(t, l, message.MessageTypeTimeTick, 4)
	barrier := appendRecoveryTestMessage(t, l, message.MessageTypeRecoveryBarrier, 5)
	ro := adaptImplsToROWAL(l, func() {})
	defer ro.Close()

	openStream := func(start message.MessageID, end message.ImmutableMessage) (recovery.RecoveryStream, *wab.WriteAheadBuffer) {
		buffer := wab.NewWriteAheadBuffer(l.Channel().Name, mlog.With(), 1024*1024, time.Hour, end)
		stream := newRecoveryStreamBuilder(ro, buffer, make(chan struct{})).Build(recovery.BuildRecoveryStreamParam{
			StartCheckpoint: start, RecoveryBarrier: end,
		})
		return stream, buffer
	}
	drain := func(stream recovery.RecoveryStream, end message.ImmutableMessage) []message.ImmutableTxnMessage {
		var transactions []message.ImmutableTxnMessage
		for {
			msg := receiveRecoveryTestMessage(t, stream)
			if transaction, ok := msg.(message.ImmutableTxnMessage); ok {
				transactions = append(transactions, transaction)
			}
			if msg.MessageType() == message.MessageTypeRecoveryBarrier && msg.MessageID().EQ(end.MessageID()) {
				return transactions
			}
		}
	}
	stream, buffer := openStream(historical.MessageID(), barrier)
	require.Empty(t, drain(stream, barrier))
	snapshot := &recovery.RecoverySnapshot{TxnBuffer: stream.TxnBuffer()}
	require.Len(t, snapshot.TxnBuffer.GetUncommittedMessageBuilder(), 1)
	_ = stream.Close()
	buffer.Close()
	manager := txn.NewTxnManager(l.Channel(), snapshot.TxnBuffer.GetUncommittedMessageBuilder())
	impl := timetick.NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{
		WAL:         syncutil.NewFuture[wal.WAL](),
		ChannelInfo: l.Channel(), LastTimeTickMessage: barrier,
		LastConfirmedMessageID: determineLastConfirmedMessageID(barrier.MessageID(), snapshot.TxnBuffer),
		TxnManager:             manager, MVCCManager: mvcc.NewMVCCManager(barrier.TimeTick()), InitialRecoverSnapshot: snapshot,
	})
	defer func() {
		if impl != nil {
			impl.Close()
		}
	}()
	syncOperator := resource.Resource().TimeTickInspector().MustGetOperator(l.Channel())
	// Exercise the inspector's sync path even when this test finishes before its
	// timer fires. The unfulfilled WAL future must wait for cancellation safely.
	syncCtx, cancelSync := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancelSync()
	syncOperator.Sync(syncCtx, false)
	require.ErrorIs(t, syncCtx.Err(), context.DeadlineExceeded)
	operator := syncOperator.(interface{ AckManager() *ack.AckManager })
	persist := func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		for {
			id, err := l.Append(ctx, msg)
			if err == nil {
				return id, nil
			}
			if err.Error() != "random error" {
				return nil, err
			}
		}
	}
	appendMsg := func(msg message.MutableMessage) message.ImmutableMessage {
		extra := &utility.ExtraAppendResult{}
		id, err := impl.DoAppend(utility.WithExtraAppendResult(ctx, extra), msg, persist)
		require.NoError(t, err)
		return msg.WithTimeTick(extra.TimeTick).WithLastConfirmed(extra.LastConfirmedMessageID).IntoImmutableMessage(id)
	}
	sync := func() message.ImmutableMessage {
		details, err := operator.AckManager().SyncAndGetAcknowledged(ctx)
		require.NoError(t, err)
		batch := ack.NewAckDetails()
		batch.AddDetails(details)
		msg := timetick.NewTimeTickMsg(batch.LastAllAcknowledgedTimestamp(), batch.EarliestLastConfirmedMessageID(), 0, true)
		id, err := impl.DoAppend(utility.WithExtraAppendResult(ctx, &utility.ExtraAppendResult{}), msg, persist)
		require.NoError(t, err)
		return msg.IntoImmutableMessage(id)
	}
	// Several real ACKs and TT batches must not unpin the recovered Begin.
	for n := 0; n < 3; n++ {
		appendMsg(message.CreateTestEmptyInsertMesage(1, nil))
		sync()
	}
	checkpoint := sync()
	require.True(t, checkpoint.LastConfirmedMessageID().LT(begin.MessageID()))
	commitMsg := message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{BodyCnt: 1}).WithBody(&message.CommitTxnMessageBody{}).
		MustBuildMutable().WithTxnContext(*begin.TxnContext())
	commit := appendMsg(commitMsg)
	require.Greater(t, commit.TimeTick(), checkpoint.TimeTick())
	confirmed := sync()
	end := appendRecoveryTestMessage(t, l, message.MessageTypeRecoveryBarrier, confirmed.TimeTick()+1)
	for _, name := range []string{"fresh scanner", "second crash from pre-commit checkpoint"} {
		t.Run(name, func(t *testing.T) {
			reader, buffer := openStream(checkpoint.LastConfirmedMessageID(), end)
			defer buffer.Close()
			defer reader.Close()
			transactions := drain(reader, end)
			require.Len(t, transactions, 1)
			transaction := transactions[0]
			require.Greater(t, transaction.TimeTick(), checkpoint.TimeTick())
			require.True(t, transaction.Begin().MessageID().EQ(begin.MessageID()))
			require.True(t, transaction.Commit().MessageID().EQ(commit.MessageID()))
			require.Equal(t, 1, transaction.Size())
			require.NoError(t, transaction.RangeOver(func(msg message.ImmutableMessage) error {
				require.True(t, msg.MessageID().EQ(body.MessageID()))
				return nil
			}))
		})
	}
	// A handoff reconstructs a result from that replay, even though its active
	// session is absent. It must not append another Commit or allocate a new TT.
	reader, buffer := openStream(checkpoint.LastConfirmedMessageID(), end)
	results := utility.NewTxnTombstones()
	results.Advance(end.TimeTick())
	for _, transaction := range drain(reader, end) {
		results.Observe(transaction)
	}
	_ = reader.Close()
	buffer.Close()
	impl.Close()
	impl = nil
	reopened := timetick.NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{
		WAL:         syncutil.NewFuture[wal.WAL](),
		ChannelInfo: l.Channel(), LastTimeTickMessage: end, LastConfirmedMessageID: end.MessageID(),
		TxnManager: txn.NewTxnManager(l.Channel(), nil), MVCCManager: mvcc.NewMVCCManager(end.TimeTick()),
		InitialRecoverSnapshot: &recovery.RecoverySnapshot{TxnTombstones: results},
	})
	defer reopened.Close()
	extra := &utility.ExtraAppendResult{}
	id, err := reopened.DoAppend(utility.WithExtraAppendResult(ctx, extra), commitMsg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Error("recovered tombstone must not append")
		return nil, context.Canceled
	})
	require.NoError(t, err)
	require.True(t, id.EQ(commit.MessageID()))
	require.Equal(t, commit.TimeTick(), extra.TimeTick)
	require.True(t, commit.LastConfirmedMessageID().EQ(extra.LastConfirmedMessageID))
}

type recoverySnapshotCapture struct {
	snapshot *recovery.RecoverySnapshot
}

func (c *recoverySnapshotCapture) Build(param *interceptors.InterceptorBuildParam) interceptors.Interceptor {
	c.snapshot = param.InitialRecoverSnapshot
	return timetick.NewInterceptorBuilder().Build(param)
}

// Only WAL records survive the crash. The successor reads its checkpoint, replays
// the durable prefix and answers Commit using a newly constructed session manager.
func TestHardCrashRecoveryCommitOutcome(t *testing.T) {
	const (
		active  = "active"
		expired = "expired"
		missing = "missing"
		cached  = "cached"
	)
	for _, tc := range []struct {
		name       string
		barrier    time.Duration
		events     []message.MessageType // after the original Begin and body
		replicated bool
		afterDrop  bool // replay floor is after the recorded outcome
		want       string
	}{
		{name: "inside keepalive", barrier: 5 * time.Second, want: active},
		{name: "past keepalive", barrier: 11 * time.Second, want: expired},
		{name: "session TTL and grace", barrier: 20 * time.Second, want: expired},
		{name: "manual flush", barrier: 5 * time.Second, events: []message.MessageType{message.MessageTypeManualFlush}, want: expired},
		{name: "flush all", barrier: 5 * time.Second, events: []message.MessageType{message.MessageTypeFlushAll}, want: expired},
		{name: "rollback", barrier: 5 * time.Second, events: []message.MessageType{message.MessageTypeRollbackTxn}, want: expired},
		{name: "rollback aged out", barrier: 2 * time.Minute, events: []message.MessageType{message.MessageTypeRollbackTxn}, want: missing},
		{name: "rollback before replay floor", barrier: 5 * time.Second, events: []message.MessageType{message.MessageTypeRollbackTxn}, afterDrop: true, want: missing},
		{name: "native commit", barrier: 5 * time.Second, events: []message.MessageType{message.MessageTypeCommitTxn}, want: cached},
		{name: "CDC reused active", replicated: true, barrier: 20 * time.Second, events: []message.MessageType{message.MessageTypeManualFlush, message.MessageTypeBeginTxn, message.MessageTypeInsert}, want: active},
		{name: "CDC reused committed", replicated: true, barrier: 20 * time.Second, events: []message.MessageType{message.MessageTypeManualFlush, message.MessageTypeBeginTxn, message.MessageTypeInsert, message.MessageTypeCommitTxn}, want: missing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			catalog := &mock_metastore.MockStreamingNodeCataLog{}
			vchannels := []*streamingpb.VChannelMeta{{
				Vchannel: "v1", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, CheckpointTimeTick: 1,
				CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
					CollectionId: 1,
					Schemas: []*streamingpb.CollectionSchemaOfVChannel{{
						Schema: &schemapb.CollectionSchema{}, State: streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL, CheckpointTimeTick: 1,
					}},
				},
			}}
			defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).ListVChannel).Return(vchannels, nil).Build().UnPatch()
			defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).ListQueryViews).Return(nil, nil).Build().UnPatch()
			defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).ListSegmentAssignment).Return(nil, nil).Build().UnPatch()
			defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).SaveRecoverySnapshot).Return(nil).Build().UnPatch()
			resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog),
				resource.OptChunkManager(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))))
			t.Cleanup(resource.Resource().TimeTickInspector().Close)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			l := newRecoveryTestWAL(t)
			t0 := tsoutil.ComposeTSByTime(time.Now().Add(-tc.barrier))
			floor := appendRecoveryTestMessage(t, l, message.MessageTypeTimeTick, t0)
			cp := &utility.WALCheckpoint{Magic: utility.RecoveryMagicRecoveryStorageV2, MessageID: floor.MessageID(), TimeTick: t0}
			txnCtx := message.TxnContext{TxnID: 1, Keepalive: 10 * time.Second}
			if tc.replicated {
				txnCtx.Keepalive = message.TxnKeepaliveInfinite
				cp.ReplicateCheckpoint = (&utility.ReplicateCheckpoint{ClusterID: "source", MessageID: floor.MessageID()}).IntoProto()
			}
			var lastBegin, durableCommit message.ImmutableMessage
			for i, kind := range append([]message.MessageType{message.MessageTypeBeginTxn, message.MessageTypeInsert}, tc.events...) {
				tt := t0 + uint64(i+1)
				var msg message.MutableMessage
				switch kind {
				case message.MessageTypeManualFlush:
					msg = message.NewManualFlushMessageBuilderV2().WithVChannel("v1").WithUnreplicable().
						WithHeader(&message.ManualFlushMessageHeader{}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable()
				case message.MessageTypeFlushAll:
					msg = message.NewFlushAllMessageBuilderV2().WithVChannel("v1").WithUnreplicable().
						WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).MustBuildMutable()
				default:
					msg = recoveryTestMessage(t, kind, tt).WithTxnContext(txnCtx)
					if tc.replicated {
						// Replayed Begin/body use the same source IDs and source Commit TimeTick.
						sourceID := map[message.MessageType]int64{
							message.MessageTypeBeginTxn:  1,
							message.MessageTypeInsert:    2,
							message.MessageTypeCommitTxn: 3,
						}[kind]
						msg = msg.WithReplicateHeader(&message.ReplicateHeader{
							ClusterID: "source", VChannel: "v1", TimeTick: t0,
							MessageID: walimplstest.NewTestMessageID(sourceID), LastConfirmedMessageID: floor.MessageID(),
						})
					}
				}
				record := persistRecoveryTestMessage(t, l, msg.WithTimeTick(tt).WithLastConfirmed(floor.MessageID()))
				switch kind {
				case message.MessageTypeBeginTxn:
					lastBegin = record
				case message.MessageTypeCommitTxn:
					durableCommit = record
				}
			}
			if tc.afterDrop {
				floor = appendRecoveryTestMessage(t, l, message.MessageTypeTimeTick, t0+10)
				cp = &utility.WALCheckpoint{Magic: utility.RecoveryMagicRecoveryStorageV2, MessageID: floor.MessageID(), TimeTick: floor.TimeTick()}
			}
			barrier := appendRecoveryTestMessage(t, l, message.MessageTypeRecoveryBarrier, tsoutil.AddPhysicalDurationOnTs(t0, tc.barrier))
			// Replay to the durable startup barrier on the successor.
			defer mockey.Mock(sendFirstTimeTick).Return(barrier, nil).Build().UnPatch()
			defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).GetConsumeCheckpoint).Return(cp.IntoProto(), nil).Build().UnPatch()
			defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).GetSalvageCheckpoint).Return(nil, nil).Build().UnPatch()
			capture := &recoverySnapshotCapture{}
			opener := NewOpenerAdaptor([]interceptors.InterceptorBuilder{capture}).(*openerAdaptorImpl)
			reopened, err := opener.openWriter(ctx, l, &wal.OpenOption{Channel: l.Channel()}, nil, nil, nil)
			require.NoError(t, err)
			defer reopened.Close()
			manager := reopened.(*walAdaptorImpl).param.TxnManager
			defer manager.FailTxnAtVChannel("", barrier.TimeTick())
			snapshot := capture.snapshot
			require.NotNil(t, snapshot)
			buffer := snapshot.TxnBuffer
			require.Equal(t, tc.want == expired, buffer.ExpiredTxns().Contains(txnCtx.TxnID))
			session, err := manager.GetSessionOfTxn(txnCtx.TxnID)
			switch tc.want {
			case active:
				require.NoError(t, err)
				require.Equal(t, message.TxnStateInFlight, session.State())
				begin, body := buffer.GetUncommittedMessageBuilder()[txnCtx.TxnID].Messages()
				require.Equal(t, lastBegin.MessageID(), begin.MessageID())
				require.Len(t, body, 1)
			case expired:
				require.True(t, status.AsStreamingError(err).IsTxnExpired(), "%v", err)
			default:
				require.True(t, status.AsStreamingError(err).IsTxnNotFound(), "%v", err)
			}
			result := snapshot.TxnTombstones.Get(txnCtx.TxnID, "v1")
			if tc.replicated {
				require.Nil(t, result)
				if durableCommit != nil {
					require.Equal(t, durableCommit.ReplicateHeader().TimeTick, snapshot.PChannelControl.GetReplicateCheckpoint().GetTimeTick())
				}
				return
			}
			require.Equal(t, tc.want == cached, result != nil)
			commit := recoveryTestMessage(t, message.MessageTypeCommitTxn, 1).WithTxnContext(txnCtx)
			appendResult, err := reopened.Append(ctx, commit)
			switch tc.want {
			case expired:
				require.True(t, status.AsStreamingError(err).IsTxnExpired(), "%v", err)
			case missing:
				require.True(t, status.AsStreamingError(err).IsTxnNotFound(), "%v", err)
			case active:
				require.NoError(t, err)
				require.Equal(t, message.TxnStateCommitted, session.State())
			case cached:
				require.NoError(t, err)
				require.Equal(t, durableCommit.MessageID(), appendResult.MessageID)
				require.Equal(t, durableCommit.TimeTick(), appendResult.TimeTick)
				require.Equal(t, durableCommit.LastConfirmedMessageID(), appendResult.LastConfirmedMessageID)
				require.Equal(t, durableCommit.TxnContext(), appendResult.TxnCtx)
			}
		})
	}
}
