package adaptor

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/streamingnode/server/flusher/flusherimpl"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/ack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/registry"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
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
	historical := appendRecoveryTestMessage(t, l, message.MessageTypeTimeTick, 1)
	begin := appendRecoveryTestMessage(t, l, message.MessageTypeBeginTxn, 2)
	body := appendRecoveryTestMessage(t, l, message.MessageTypeInsert, 3)
	appendRecoveryTestMessage(t, l, message.MessageTypeTimeTick, 4)
	barrier := appendRecoveryTestMessage(t, l, message.MessageTypeTimeTick, 5)
	ro := adaptImplsToROWAL(l, func() {})
	defer ro.Close()

	openStream := func(start message.MessageID, end message.ImmutableMessage) recovery.RecoveryStream {
		return newRecoveryStreamBuilder(ro).Build(recovery.BuildRecoveryStreamParam{
			StartCheckpoint: start, EndTimeTick: end.TimeTick(),
		})
	}
	drain := func(stream recovery.RecoveryStream, end message.ImmutableMessage) []message.ImmutableTxnMessage {
		var transactions []message.ImmutableTxnMessage
		for {
			msg := receiveRecoveryTestMessage(t, stream)
			if transaction, ok := msg.(message.ImmutableTxnMessage); ok {
				transactions = append(transactions, transaction)
			}
			if msg.MessageType() == message.MessageTypeTimeTick && msg.MessageID().EQ(end.MessageID()) {
				return transactions
			}
		}
	}
	stream := openStream(historical.MessageID(), barrier)
	require.Empty(t, drain(stream, barrier))
	snapshot := &recovery.RecoverySnapshot{TxnBuffer: stream.TxnBuffer()}
	require.Len(t, snapshot.TxnBuffer.GetUncommittedMessageBuilder(), 1)
	_ = stream.Close()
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
	end := appendRecoveryTestMessage(t, l, message.MessageTypeTimeTick, confirmed.TimeTick()+1)
	for _, name := range []string{"fresh scanner", "second crash from pre-commit checkpoint"} {
		t.Run(name, func(t *testing.T) {
			reader := openStream(checkpoint.LastConfirmedMessageID(), end)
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
	reader := openStream(checkpoint.LastConfirmedMessageID(), end)
	results := utility.NewTxnTombstones()
	results.Advance(end.TimeTick())
	for _, transaction := range drain(reader, end) {
		results.Observe(transaction)
	}
	_ = reader.Close()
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
			vchannels := []*streamingpb.VChannelMeta{{Vchannel: "v1", CollectionInfo: &streamingpb.CollectionInfoOfVChannel{}}}
			defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).ListVChannel).Return(vchannels, nil).Build().UnPatch()
			defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).ListSegmentAssignment).Return(nil, nil).Build().UnPatch()
			defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).SaveConsumeCheckpoint).Return(nil).Build().UnPatch()
			resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
			t.Cleanup(resource.Resource().TimeTickInspector().Close)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			l := newRecoveryTestWAL(t)
			t0 := tsoutil.ComposeTSByTime(time.Now().Add(-tc.barrier))
			floor := appendRecoveryTestMessage(t, l, message.MessageTypeTimeTick, t0)
			cp := &utility.WALCheckpoint{MessageID: floor.MessageID(), TimeTick: t0}
			txnCtx := message.TxnContext{TxnID: 1, Keepalive: 10 * time.Second}
			if tc.replicated {
				txnCtx.Keepalive = message.TxnKeepaliveInfinite
				cp.ReplicateCheckpoint = &utility.ReplicateCheckpoint{ClusterID: "source", MessageID: floor.MessageID()}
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
				cp = &utility.WALCheckpoint{MessageID: floor.MessageID(), TimeTick: floor.TimeTick()}
			}
			barrier := appendRecoveryTestMessage(t, l, message.MessageTypeTimeTick, tsoutil.AddPhysicalDurationOnTs(t0, tc.barrier))
			// Use the durable barrier as the successor's first TimeTick. Leave the catalog
			// and the background data flusher outside this transaction recovery test.
			defer mockey.Mock(sendFirstTimeTick).Return(barrier, nil).Build().UnPatch()
			defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).GetConsumeCheckpoint).Return(cp.IntoProto(), nil).Build().UnPatch()
			defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).GetSalvageCheckpoint).Return(nil, nil).Build().UnPatch()
			var rs recovery.RecoveryStorage
			defer mockey.Mock(flusherimpl.RecoverWALFlusher).To(func(param *flusherimpl.RecoverWALFlusherParam) *flusherimpl.WALFlusherImpl {
				rs = param.RecoveryStorage
				return nil
			}).Build().UnPatch()
			opener := NewOpenerAdaptor([]interceptors.InterceptorBuilder{timetick.NewInterceptorBuilder()}).(*openerAdaptorImpl)
			reopened, err := opener.openRWWAL(ctx, l, &wal.OpenOption{Channel: l.Channel()})
			require.NoError(t, err)
			defer rs.Close()
			defer reopened.Close()
			param := reopened.(*walAdaptorImpl).param
			snapshot := param.InitialRecoverSnapshot
			buffer := snapshot.TxnBuffer
			require.Equal(t, tc.want == expired, buffer.ExpiredTxns().Contains(txnCtx.TxnID))
			manager := param.TxnManager
			defer manager.FailTxnAtVChannel("", barrier.TimeTick())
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
					require.Equal(t, durableCommit.ReplicateHeader().TimeTick, snapshot.Checkpoint.ReplicateCheckpoint.TimeTick)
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

func recoveryTestMessage(t *testing.T, kind message.MessageType, tt uint64) message.MutableMessage {
	t.Helper()
	var msg message.MutableMessage
	var err error
	switch kind {
	case message.MessageTypeTimeTick:
		msg, err = message.NewTimeTickMessageBuilderV1().WithVChannel("").WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).BuildMutable()
	case message.MessageTypeBeginTxn:
		msg, err = message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).BuildMutable()
	case message.MessageTypeInsert:
		msg, err = message.NewInsertMessageBuilderV1().WithVChannel("v1").WithHeader(&message.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{}).BuildMutable()
	case message.MessageTypeCommitTxn:
		msg, err = message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).BuildMutable()
	case message.MessageTypeRollbackTxn:
		msg, err = message.NewRollbackTxnMessageBuilderV2().WithVChannel("v1").WithHeader(&message.RollbackTxnMessageHeader{}).WithBody(&message.RollbackTxnMessageBody{}).BuildMutable()
	default:
		t.Fatalf("unsupported message type: %s", kind)
	}
	require.NoError(t, err)
	if kind != message.MessageTypeTimeTick {
		msg = msg.WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: message.TxnKeepaliveInfinite})
	}
	return msg.WithTimeTick(tt).WithLastConfirmed(walimplstest.NewTestMessageID(0))
}

func newRecoveryTestWAL(t *testing.T) walimpls.WALImpls {
	t.Helper()
	opener, err := registry.MustGetBuilder(message.WALNameTest).Build()
	require.NoError(t, err)
	t.Cleanup(opener.Close)
	l, err := opener.Open(context.Background(), &walimpls.OpenOption{Channel: types.PChannelInfo{
		Name: "recovery-" + funcutil.GenRandomStr(), Term: 1, AccessMode: types.AccessModeRW,
	}})
	require.NoError(t, err)
	t.Cleanup(l.Close)
	return l
}

func appendRecoveryTestMessage(t *testing.T, l walimpls.WALImpls, kind message.MessageType, tt uint64) message.ImmutableMessage {
	t.Helper()
	return persistRecoveryTestMessage(t, l, recoveryTestMessage(t, kind, tt))
}

func persistRecoveryTestMessage(t *testing.T, l walimpls.WALImpls, msg message.MutableMessage) message.ImmutableMessage {
	t.Helper()
	// The test WAL occasionally rejects an append before writing it. Retry only
	// that injected failure; every successful append still has one physical record.
	var id message.MessageID
	var err error
	for attempt := 0; attempt < 100; attempt++ {
		id, err = l.Append(context.Background(), msg)
		if err == nil {
			break
		}
		require.EqualError(t, err, "random error")
	}
	require.NoError(t, err)
	return msg.IntoImmutableMessage(id)
}

func receiveRecoveryTestMessage(t *testing.T, stream recovery.RecoveryStream) message.ImmutableMessage {
	t.Helper()
	select {
	case msg, ok := <-stream.Chan():
		require.True(t, ok, "recovery stream closed")
		return msg
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for recovery stream")
		return nil
	}
}
