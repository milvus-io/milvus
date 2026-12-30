package timetick

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestTimeTickCommitAppendSuccessCommits(t *testing.T) {
	impl := newTestTimeTickAppendInterceptor(t)
	commit, session := newCommitTxnMessageForExistingSession(t, impl, "v1", message.MessageTypeInsert)
	expectedMsgID := walimplstest.NewTestMessageID(2)

	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	msgID, err := impl.DoAppend(ctx, commit, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return expectedMsgID, nil
	})

	require.NoError(t, err)
	require.True(t, expectedMsgID.EQ(msgID))
	require.Equal(t, message.TxnStateCommitted, session.State())
	requireCommitAckerSuccess(t, impl, session)
}

func TestTimeTickBodyCountMismatchNeverAppendsCommit(t *testing.T) {
	impl := newTestTimeTickAppendInterceptor(t)
	commit, session := newCommitTxnMessageForExistingSession(t, impl, "v1")
	message.MustAsMutableCommitTxnMessageV2(commit).OverwriteHeader(&message.CommitTxnMessageHeader{BodyCnt: 1})
	cleaned := false
	session.RegisterCleanup(func() { cleaned = true }, 0)
	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err := impl.DoAppend(ctx, commit, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("count mismatch must reject before WAL append")
		return nil, nil
	})
	require.True(t, status.AsStreamingError(err).IsTxnExpired())
	require.Equal(t, message.TxnStateRollbacked, session.State())
	require.True(t, cleaned)
	requireCommitAckerError(t, impl, err)
}

func TestTimeTickRejectsEmptyCommitBeforeWALAppend(t *testing.T) {
	impl := newTestTimeTickAppendInterceptor(t)
	manager := impl.operator.MVCCManager()
	manager.ApplyRecoveryBarrier("v1", 1)
	commit, session := newCommitTxnMessageForExistingSession(t, impl, "v1")
	before := queryFrontier(t, manager, "v1")
	ctx := utility.WithExtraAppendResult(t.Context(), &utility.ExtraAppendResult{})
	_, err := impl.DoAppend(ctx, commit, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("empty commit must not reach WAL append")
		return nil, nil
	})
	require.ErrorContains(t, err, "cannot commit an empty transaction")
	require.Equal(t, message.TxnStateRollbacked, session.State())
	require.Equal(t, before, queryFrontier(t, manager, "v1"))
	requireCommitAckerError(t, impl, err)
}

func TestTimeTickCommitAdmissionRejects(t *testing.T) {
	impl := newTestTimeTickAppendInterceptor(t)
	commit, session := newCommitTxnMessageForExistingSession(t, impl, "v1", message.MessageTypeInsert)
	expectedErr := errors.New("validation rejected")

	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err := impl.DoAppend(ctx, commit, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return nil, txn.MarkCommitAdmissionRejected(expectedErr)
	})

	require.ErrorIs(t, err, expectedErr)
	require.True(t, txn.IsCommitAdmissionRejected(err))
	require.Equal(t, message.TxnStateRollbacked, session.State())
	requireCommitAckerError(t, impl, expectedErr)
}

func TestCommitCancellationKeepsReferencesForRecovery(t *testing.T) {
	for _, replicated := range []bool{false, true} {
		t.Run(map[bool]string{false: "local", true: "replicated"}[replicated], func(t *testing.T) {
			impl := newTestTimeTickAppendInterceptor(t)
			commit, session := newCommitTxnMessageForExistingSession(t, impl, "v1", message.MessageTypeInsert)
			if replicated {
				commit = commit.WithReplicateHeader(&message.ReplicateHeader{ClusterID: "source", MessageID: walimplstest.NewTestMessageID(3), LastConfirmedMessageID: walimplstest.NewTestMessageID(0), TimeTick: 100, VChannel: "v1"})
			}
			cleaned := false
			session.RegisterCleanup(func() { cleaned = true }, 0)
			walCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx := utility.WithExtraAppendResult(walCtx, &utility.ExtraAppendResult{})
			_, err := impl.DoAppend(ctx, commit, func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
				cancel() // The WAL lifecycle ends; this session is not reused for retry.
				return nil, ctx.Err()
			})
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, message.TxnStateOnCommit, session.State())
			require.False(t, cleaned)
			requireCommitAckerError(t, impl, err)
			impl.txnManager.FailTxnAtVChannel("", 1)
			require.True(t, cleaned)
		})
	}
}

func requireCommitAckerSuccess(t *testing.T, impl *timeTickAppendInterceptor, session *txn.TxnSession) {
	t.Helper()
	details, err := impl.operator.AckManager().SyncAndGetAcknowledged(context.Background())
	require.NoError(t, err)
	for _, detail := range details {
		if detail.Message != nil && detail.Message.MessageType() == message.MessageTypeCommitTxn {
			require.NoError(t, detail.Err)
			require.Same(t, session, detail.TxnSession)
			return
		}
	}
	t.Fatal("commit acker was not completed with the committed transaction")
}

func requireCommitAckerError(t *testing.T, impl *timeTickAppendInterceptor, expectedErr error) {
	t.Helper()
	details, err := impl.operator.AckManager().SyncAndGetAcknowledged(context.Background())
	require.NoError(t, err)
	for _, detail := range details {
		if errors.Is(detail.Err, expectedErr) {
			return
		}
	}
	t.Fatal("commit acker did not retain the inner append error")
}

func newTestTimeTickAppendInterceptor(t *testing.T) *timeTickAppendInterceptor {
	t.Helper()
	paramtable.Init()
	resource.InitForTest(t)

	lastConfirmed := walimplstest.NewTestMessageID(0)
	lastTimeTick := NewTimeTickMsg(1, lastConfirmed, 0, true).IntoImmutableMessage(lastConfirmed)
	txnManager := txn.NewTxnManager(types.PChannelInfo{Name: "test"}, nil)
	<-txnManager.RecoverDone()

	param := &interceptors.InterceptorBuildParam{
		ChannelInfo:            types.PChannelInfo{Name: "test"},
		LastTimeTickMessage:    lastTimeTick,
		LastConfirmedMessageID: lastConfirmed,
		MVCCManager:            mvcc.NewMVCCManager(lastTimeTick.TimeTick()),
		TxnManager:             txnManager,
	}
	impl, ok := NewInterceptorBuilder().Build(param).(*timeTickAppendInterceptor)
	require.True(t, ok)
	t.Cleanup(impl.Close)
	return impl
}

func newCommitTxnMessageForExistingSession(
	t *testing.T,
	impl *timeTickAppendInterceptor,
	vchannel string,
	bodies ...message.MessageType,
) (message.MutableMessage, *txn.TxnSession) {
	t.Helper()

	var txnContext *message.TxnContext
	begin := message.NewBeginTxnMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.BeginTxnMessageHeader{KeepaliveMilliseconds: time.Second.Milliseconds()}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable()
	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err := impl.DoAppend(ctx, begin, func(_ context.Context, msg message.MutableMessage) (message.MessageID, error) {
		txnContext = msg.TxnContext()
		return walimplstest.NewTestMessageID(1), nil
	})
	require.NoError(t, err)
	require.NotNil(t, txnContext)

	session, err := impl.txnManager.GetSessionOfTxn(txnContext.TxnID)
	require.NoError(t, err)
	for _, typ := range bodies {
		body := message.NewMutableMessageBeforeAppend(nil, map[string]string{"_t": strconv.Itoa(int(typ)), "_vc": vchannel}).WithTxnContext(*txnContext)
		_, err := impl.DoAppend(ctx, body, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			return walimplstest.NewTestMessageID(1), nil
		})
		require.NoError(t, err)
	}

	return message.NewCommitTxnMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.CommitTxnMessageHeader{}).
		WithBody(&message.CommitTxnMessageBody{}).
		MustBuildMutable().
		WithTxnContext(*txnContext), session
}

func TestTimeTickUpsertBodyCompletion(t *testing.T) {
	for _, tc := range []struct {
		name       string
		deleteRows uint64
		fail       bool
	}{
		{"rows", 0, false}, {"replacement", 1, false}, {"failed-replacement", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			impl := newTestTimeTickAppendInterceptor(t)
			commit, session := newCommitTxnMessageForExistingSession(t, impl, "v1", message.MessageTypeInsert)
			body := message.NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(&message.UpsertMessageHeader{DeleteRows: tc.deleteRows}).WithBody(&message.UpsertMessageBody{}).MustBuildMutable().WithTxnContext(session.TxnContext())
			ctx := utility.WithExtraAppendResult(t.Context(), &utility.ExtraAppendResult{})
			appendErr := errors.New("body append failed")
			_, err := impl.DoAppend(ctx, body, func(context.Context, message.MutableMessage) (message.MessageID, error) {
				if tc.fail {
					return nil, appendErr
				}
				return walimplstest.NewTestMessageID(2), nil
			})
			count := uint64(2)
			if tc.fail {
				require.ErrorIs(t, err, appendErr)
				count = 1
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.fail || tc.deleteRows == 0, session.IsInsertOnly())
			message.MustAsMutableCommitTxnMessageV2(commit).OverwriteHeader(&message.CommitTxnMessageHeader{BodyCnt: count})
			_, err = impl.DoAppend(ctx, commit, func(context.Context, message.MutableMessage) (message.MessageID, error) {
				return walimplstest.NewTestMessageID(3), nil
			})
			require.NoError(t, err, "only successful logical bodies count toward Commit")
			require.Equal(t, message.TxnStateCommitted, session.State())
		})
	}
}

func TestTimeTickBeginAndCommitTxnSplitStateAdmission(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(t)

	const vc = "test_10v0"
	var currentState splitstate.State
	shardMgr := mock_shards.NewMockShardManager(t)
	shardMgr.EXPECT().SplitState(vc).RunAndReturn(func(string) splitstate.State {
		return currentState
	})

	lastConfirmed := walimplstest.NewTestMessageID(0)
	lastTimeTick := NewTimeTickMsg(1, lastConfirmed, 0, true).IntoImmutableMessage(lastConfirmed)
	txnManager := txn.NewTxnManager(types.PChannelInfo{Name: "test"}, nil)
	<-txnManager.RecoverDone()

	param := &interceptors.InterceptorBuildParam{
		ChannelInfo:            types.PChannelInfo{Name: "test"},
		LastTimeTickMessage:    lastTimeTick,
		LastConfirmedMessageID: lastConfirmed,
		MVCCManager:            mvcc.NewMVCCManager(lastTimeTick.TimeTick()),
		TxnManager:             txnManager,
		ShardManager:           shardMgr,
	}
	impl, ok := NewInterceptorBuilder().Build(param).(*timeTickAppendInterceptor)
	require.True(t, ok)
	t.Cleanup(impl.Close)

	const t1, t2 = "test_10v1", "test_10v2"
	splitMeta := &streamingpb.VChannelSplitState{SplitTaskId: 42, SourceVchannel: vc, TargetVchannels: []string{t1, t2}}
	tag := &message.SplitTarget{Ordinal: 0, Vchannel: t1}

	newOpenCommit := func(st *message.SplitTarget) (message.MutableMessage, *txn.TxnSession) {
		t.Helper()
		var txnContext *message.TxnContext
		begin := message.NewBeginTxnMessageBuilderV2().
			WithVChannel(vc).
			WithHeader(&message.BeginTxnMessageHeader{KeepaliveMilliseconds: time.Second.Milliseconds()}).
			WithBody(&message.BeginTxnMessageBody{}).
			MustBuildMutable()
		ctx := utility.WithExtraAppendResult(t.Context(), &utility.ExtraAppendResult{})
		_, err := impl.DoAppend(ctx, begin, func(_ context.Context, msg message.MutableMessage) (message.MessageID, error) {
			txnContext = msg.TxnContext()
			return walimplstest.NewTestMessageID(1), nil
		})
		require.NoError(t, err)
		session, err := impl.txnManager.GetSessionOfTxn(txnContext.TxnID)
		require.NoError(t, err)
		b := message.NewInsertMessageBuilderV2().WithVChannel(vc).
			WithHeader(&message.InsertMessageHeaderV2{CollectionId: 10}).WithBody(&message.InsertMessageBody{})
		if st != nil {
			b = b.WithSplitTarget(st)
		}
		_, err = impl.DoAppend(ctx, b.MustBuildMutable().WithTxnContext(*txnContext), func(context.Context, message.MutableMessage) (message.MessageID, error) {
			return walimplstest.NewTestMessageID(1), nil
		})
		require.NoError(t, err)
		return message.NewCommitTxnMessageBuilderV2().
			WithVChannel(vc).
			WithHeader(&message.CommitTxnMessageHeader{}).
			WithBody(&message.CommitTxnMessageBody{}).
			MustBuildMutable().
			WithTxnContext(*txnContext), session
	}

	// 1. BeginTxn & CommitTxn succeed in VCHANNEL_STATE_NORMAL and VCHANNEL_STATE_SPLIT_SOURCE_PREPARING.
	for _, tc := range []struct {
		state splitstate.State
		tag   *message.SplitTarget
	}{
		{state: splitstate.State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL}},
		{state: splitstate.State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, Split: splitMeta}, tag: tag},
	} {
		currentState = tc.state
		commit, session := newOpenCommit(tc.tag)
		ctx := utility.WithExtraAppendResult(t.Context(), &utility.ExtraAppendResult{})
		_, err := impl.DoAppend(ctx, commit, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			return walimplstest.NewTestMessageID(10), nil
		})
		require.NoError(t, err, tc.state.VChannelState.String())
		require.Equal(t, message.TxnStateCommitted, session.State())
	}

	// Open one active session while shard is SPLIT_SOURCE_PREPARING, then transition shard to fenced states
	// to verify an in-flight CommitTxn is rejected under vchannelLocker BEFORE AllocateForAppend / handleCommit.
	currentState = splitstate.State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, Split: splitMeta}
	pendingCommit, openSession := newOpenCommit(tag)
	mvccBefore := impl.operator.MVCCManager().GetMVCCOfVChannel(vc).Timetick

	for _, fenced := range []streamingpb.VChannelState{
		streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING,
		streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED,
		streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED,
	} {
		currentState = splitstate.State{VChannelState: fenced}
		ctx := utility.WithExtraAppendResult(t.Context(), &utility.ExtraAppendResult{})

		begin := message.NewBeginTxnMessageBuilderV2().
			WithVChannel(vc).
			WithHeader(&message.BeginTxnMessageHeader{KeepaliveMilliseconds: time.Second.Milliseconds()}).
			WithBody(&message.BeginTxnMessageBody{}).
			MustBuildMutable()
		_, err := impl.DoAppend(ctx, begin, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("BeginTxn must not reach append on fenced shard")
			return nil, nil
		})
		require.True(t, status.AsStreamingError(err).IsShardFenced(), fenced.String())
		require.Zero(t, begin.Properties().ToRawMap()["_tt"], "TimeTick must not be allocated before split-state rejection")

		_, err = impl.DoAppend(ctx, pendingCommit, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("CommitTxn must not reach append on fenced shard")
			return nil, nil
		})
		require.True(t, status.AsStreamingError(err).IsShardFenced(), fenced.String())
		require.Equal(t, message.TxnStateInFlight, openSession.State(), "session must not enter OnCommit/Committed when fenced")
		require.Equal(t, mvccBefore, impl.operator.MVCCManager().GetMVCCOfVChannel(vc).Timetick)
	}

	// Control VChannel skips split-state fencing.
	ctrlBegin := message.NewBeginTxnMessageBuilderV2().
		WithVChannel("test_vcchan").
		WithHeader(&message.BeginTxnMessageHeader{KeepaliveMilliseconds: time.Second.Milliseconds()}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable()
	_, err := impl.DoAppend(utility.WithExtraAppendResult(t.Context(), &utility.ExtraAppendResult{}), ctrlBegin, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return walimplstest.NewTestMessageID(99), nil
	})
	require.NoError(t, err)

	// Authoritative split admission in timetick also gates DML/Update/CreateSegment before AllocateForAppend.
	currentState = splitstate.State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, Split: splitMeta}
	untaggedInsert := message.NewInsertMessageBuilderV2().WithVChannel(vc).
		WithHeader(&message.InsertMessageHeaderV2{CollectionId: 10}).WithBody(&message.InsertMessageBody{}).MustBuildMutable()
	_, err = impl.DoAppend(utility.WithExtraAppendResult(t.Context(), &utility.ExtraAppendResult{}), untaggedInsert, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("untagged insert must be rejected before append")
		return nil, nil
	})
	require.True(t, status.AsStreamingError(err).IsRoutingStale())
	require.Zero(t, untaggedInsert.Properties().ToRawMap()["_tt"])

	updateMsg := message.NewUpdateMessageBuilderV2().WithVChannel(vc).
		WithHeader(&message.UpdateMessageHeader{CollectionId: 10}).WithBody(&message.UpdateMessageBody{}).MustBuildMutable()
	_, err = impl.DoAppend(utility.WithExtraAppendResult(t.Context(), &utility.ExtraAppendResult{}), updateMsg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("update during split preparing must be rejected before append")
		return nil, nil
	})
	require.True(t, status.AsStreamingError(err).IsRoutingStale())
	require.Zero(t, updateMsg.Properties().ToRawMap()["_tt"])

	taggedUpsert := message.NewUpsertMessageBuilderV2().WithVChannel(vc).WithSplitTarget(tag).
		WithHeader(&message.UpsertMessageHeader{CollectionId: 10}).WithBody(&message.UpsertMessageBody{}).MustBuildMutable()
	_, err = impl.DoAppend(utility.WithExtraAppendResult(t.Context(), &utility.ExtraAppendResult{}), taggedUpsert, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return walimplstest.NewTestMessageID(101), nil
	})
	require.NoError(t, err)

	currentState = splitstate.State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED, Split: splitMeta}
	_, err = impl.DoAppend(utility.WithExtraAppendResult(t.Context(), &utility.ExtraAppendResult{}), taggedUpsert, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("write on SPLITTED shard must return ShardFenced")
		return nil, nil
	})
	require.True(t, status.AsStreamingError(err).IsShardFenced())
}
