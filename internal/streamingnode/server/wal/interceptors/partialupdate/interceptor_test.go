package partialupdate

import (
	"context"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	lockinterceptor "github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/lock"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	streamingtimetick "github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility/primarykey"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestPartialUpdateInterceptorBuildsIndependentPerWALState(t *testing.T) {
	budget := newVersionByteBudget(2 * estimatedVersionEntryFixedBytes)
	builder := &interceptorBuilder{versionIndexBudget: budget}
	first := builder.Build(&interceptors.InterceptorBuildParam{
		ChannelInfo: types.PChannelInfo{Name: "p1", Term: 1},
	}).(*appendInterceptor)
	second := builder.Build(&interceptors.InterceptorBuildParam{
		ChannelInfo: types.PChannelInfo{Name: "p1", Term: 2},
	}).(*appendInterceptor)

	require.NotSame(t, first.state, second.state)
	require.Same(t, globalRowLockManager, first.state.rowLocks)
	require.Same(t, first.state.rowLocks, second.state.rowLocks)
	require.NotSame(t, first.state.pkVersions, second.state.pkVersions)
	require.NotSame(t, first.state.fences, second.state.fences)
	require.Same(t, first.state.pkVersions.budget, second.state.pkVersions.budget)
	require.EqualValues(t, 1, first.state.channel.Term)
	require.EqualValues(t, 2, second.state.channel.Term)
	first.state.recordTxnBegin(10)
	require.NotNil(t, first.state.getTxn(10))
	require.Nil(t, second.state.getTxn(10))

	first.state.pkVersions.UpdateAllTyped("v1", primarykey.Keys{
		Kind:        primarykey.KindInt64,
		Int64Values: []int64{10},
	}, 100)
	longPK := strings.Repeat("x", int(estimatedVersionEntryFixedBytes))
	second.state.pkVersions.UpdateAllTyped("v2", primarykey.Keys{
		Kind:         primarykey.KindString,
		StringValues: []string{longPK},
	}, 101)
	require.Equal(t, estimatedVersionEntryFixedBytes, budget.used.Load())
	require.LessOrEqual(t, budget.used.Load(), budget.limit)
	requirePartialUpdateRetryable(t, second.state.pkVersions.VerifyTyped(
		"v2",
		primarykey.Keys{},
		100,
		102,
	))

	first.Close()
	require.Zero(t, budget.used.Load())
	second.Close()
	require.Zero(t, budget.used.Load())
}

func TestPartialUpdateInterceptorCloseAndDropPreserveSharedRowLocks(t *testing.T) {
	// Different builders and WAL terms still coordinate through the same
	// process-wide manager. Closing either tracker must not erase active locks.
	first := (&interceptorBuilder{}).Build(&interceptors.InterceptorBuildParam{
		ChannelInfo: types.PChannelInfo{Name: "p1", Term: 1},
	}).(*appendInterceptor)
	second := (&interceptorBuilder{}).Build(&interceptors.InterceptorBuildParam{
		ChannelInfo: types.PChannelInfo{Name: "p1", Term: 2},
	}).(*appendInterceptor)
	t.Cleanup(second.Close)
	require.Same(t, globalRowLockManager, first.state.rowLocks)
	require.Same(t, first.state.rowLocks, second.state.rowLocks)
	vchannel := t.Name()
	pks := primarykey.Keys{Kind: primarykey.KindInt64, Int64Values: []int64{10}}
	release := acquireTestRowLock(t, first.state.rowLocks, vchannel, pks, true)
	first.Close()
	second.state.removeDroppedVChannel(vchannel, 1)

	require.True(t, inspectTestPK(globalRowLockManager, vchannel, int64(10)).queued)
	result := startTestRowLock(context.Background(), second.state.rowLocks, vchannel,
		primarykey.Keys{Int64Values: []int64{5, 10}}, false)
	waitForTestRowLockRefs(t, second.state.rowLocks, vchannel, 2)
	requireTestRowLockPending(t, result)
	release()
	acquired := awaitTestRowLock(t, result)
	require.NoError(t, acquired.err)
	require.NotNil(t, acquired.release)
	acquired.release()
	requireTestRowLocksAvailable(t, globalRowLockManager, vchannel, 5, 10)
}

func TestPartialUpdateChainSerializesConcurrentCASCommits(t *testing.T) {
	env := newPartialUpdateChainTestEnv(t)
	readTS := env.allocateReadTS(t)
	firstTxn := env.prepareCASTxn(t, readTS, 10)
	secondTxn := env.prepareCASTxn(t, readTS, 10)
	firstCommit := newChainTestCASCommit(t, firstTxn)
	secondCommit := newChainTestCASCommit(t, secondTxn)

	firstCommitAtWAL := make(chan struct{})
	releaseFirstCommit := make(chan struct{})
	firstDone := make(chan error, 1)
	go func() {
		_, err := env.append(
			firstCommit,
			func(context.Context, message.MutableMessage) (message.MessageID, error) {
				close(firstCommitAtWAL)
				<-releaseFirstCommit
				return env.nextMessageID(), nil
			},
		)
		firstDone <- err
	}()
	receiveCommitValue(t, firstCommitAtWAL)

	var commitAppendCount atomic.Int32
	commitAppendCount.Store(1)
	secondStarted := make(chan struct{})
	secondDone := make(chan error, 1)
	go func() {
		close(secondStarted)
		_, err := env.append(
			secondCommit,
			func(context.Context, message.MutableMessage) (message.MessageID, error) {
				commitAppendCount.Add(1)
				return env.nextMessageID(), nil
			},
		)
		secondDone <- err
	}()
	receiveCommitValue(t, secondStarted)

	select {
	case err := <-secondDone:
		close(releaseFirstCommit)
		require.NoError(t, receiveCommitValue(t, firstDone))
		t.Fatalf("second CAS completed before the first commit published its write: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	close(releaseFirstCommit)
	require.NoError(t, receiveCommitValue(t, firstDone))
	requirePartialUpdateRetryable(t, receiveCommitValue(t, secondDone))
	require.EqualValues(t, 1, commitAppendCount.Load())
}

func TestPartialUpdateChainCASWaitsForOrdinaryWritePublication(t *testing.T) {
	env := newPartialUpdateChainTestEnv(t)
	readTS := env.allocateReadTS(t)
	casTxn := env.prepareCASTxn(t, readTS, 10)
	commit := newChainTestCASCommit(t, casTxn)

	writerAtWAL := make(chan struct{})
	releaseWriter := make(chan struct{})
	writerDone := make(chan error, 1)
	go func() {
		_, err := env.append(
			newDeleteMessage(&schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10}}},
			}),
			func(context.Context, message.MutableMessage) (message.MessageID, error) {
				close(writerAtWAL)
				<-releaseWriter
				return env.nextMessageID(), nil
			},
		)
		writerDone <- err
	}()
	receiveCommitValue(t, writerAtWAL)

	commitReachedWAL := make(chan struct{}, 1)
	commitDone := make(chan error, 1)
	go func() {
		_, err := env.append(
			commit,
			func(context.Context, message.MutableMessage) (message.MessageID, error) {
				commitReachedWAL <- struct{}{}
				return env.nextMessageID(), nil
			},
		)
		commitDone <- err
	}()

	select {
	case err := <-commitDone:
		close(releaseWriter)
		require.NoError(t, receiveCommitValue(t, writerDone))
		t.Fatalf("CAS completed before the ordinary writer published its PK: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	close(releaseWriter)
	require.NoError(t, receiveCommitValue(t, writerDone))
	requirePartialUpdateRetryable(t, receiveCommitValue(t, commitDone))
	select {
	case <-commitReachedWAL:
		t.Fatal("conflicting CAS CommitTxn reached the WAL")
	default:
	}
}

func TestPartialUpdateChainPublishesCASBeforeNextOrdinaryWriter(t *testing.T) {
	env := newPartialUpdateChainTestEnv(t)
	readTS := env.allocateReadTS(t)
	casTxn := env.prepareCASTxn(t, readTS, 10)
	commit := newChainTestCASCommit(t, casTxn)

	commitAtWAL := make(chan struct{})
	releaseCommit := make(chan struct{})
	commitDone := make(chan error, 1)
	var commitTS uint64
	go func() {
		_, err := env.append(
			commit,
			func(_ context.Context, msg message.MutableMessage) (message.MessageID, error) {
				commitTS = msg.TimeTick()
				close(commitAtWAL)
				<-releaseCommit
				return env.nextMessageID(), nil
			},
		)
		commitDone <- err
	}()
	receiveCommitValue(t, commitAtWAL)

	writerAtWAL := make(chan bool, 1)
	writerDone := make(chan error, 1)
	go func() {
		_, err := env.append(
			newDeleteMessage(&schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10}}},
			}),
			func(_ context.Context, msg message.MutableMessage) (message.MessageID, error) {
				writerAtWAL <- msg.TimeTick() > commitTS && env.hasPKVersionAfter("v1", int64(10), readTS)
				return env.nextMessageID(), nil
			},
		)
		writerDone <- err
	}()

	select {
	case <-writerAtWAL:
		close(releaseCommit)
		require.NoError(t, receiveCommitValue(t, commitDone))
		t.Fatal("ordinary writer reached the WAL while the CAS commit held its PK lock")
	case <-time.After(20 * time.Millisecond):
	}

	close(releaseCommit)
	require.NoError(t, receiveCommitValue(t, commitDone))
	require.True(t, receiveCommitValue(t, writerAtWAL), "next same-PK writer must see the CAS publication and receive a newer timestamp")
	require.NoError(t, receiveCommitValue(t, writerDone))
}

func TestPartialUpdateChainExpirationCleansPendingTxn(t *testing.T) {
	env := newPartialUpdateChainTestEnv(t)
	readTS := env.allocateReadTS(t)
	txnContext := env.prepareCASTxn(t, readTS, 10)
	require.NotNil(t, env.partial.state.getTxn(txnContext.TxnID))

	env.txnManager.CleanupTxnUntil(math.MaxUint64)
	require.Nil(t, env.partial.state.getTxn(txnContext.TxnID))
}

func TestPartialUpdateChainRecoveredOrdinaryTxnKeepsCommitSemantics(t *testing.T) {
	env := newPartialUpdateChainTestEnvWithRecoveredTxn(t, false)
	readTS := env.allocateReadTS(t)

	_, err := env.append(newCommitTxnMessage("v1", 1, 0), nil)
	require.NoError(t, err)
	require.True(t, env.hasPKVersionAfter("v1", 10, readTS))

	session, err := env.txnManager.GetSessionOfTxn(1)
	require.NoError(t, err)
	require.Equal(t, message.TxnStateCommitted, session.State())
}

// A recovered local CAS has no proof in the new WAL lifecycle. It takes no row
// lock; validateCommit rejects it after TimeTick has checked the session, so
// the session is rolled back and the WAL is untouched.
func TestPartialUpdateChainRecoveredLocalCASReturnsRetry(t *testing.T) {
	env := newPartialUpdateChainTestEnvWithRecoveredTxn(t, true)
	commit := newCASCommitTxnMessage(t, "v1", 1, 0)

	appended := false
	_, err := env.append(commit, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		appended = true
		return env.nextMessageID(), nil
	})
	requirePartialUpdateRetryable(t, err)
	require.True(t, txn.IsCommitAdmissionRejected(err))
	require.False(t, appended)

	session, err := env.txnManager.GetSessionOfTxn(1)
	require.NoError(t, err)
	require.Equal(t, message.TxnStateRollbacked, session.State())
}

func TestPartialUpdateChainHistoryRejectionRollsBackBeforeAppend(t *testing.T) {
	env := newPartialUpdateChainTestEnv(t)
	readTS := env.allocateReadTS(t)
	env.partial.state.historyStartTs = readTS + 1
	txnContext := env.prepareCASTxn(t, readTS, 10)
	appended := false
	_, err := env.append(newChainTestCASCommit(t, txnContext), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		appended = true
		return env.nextMessageID(), nil
	})
	requirePartialUpdateRetryable(t, err)
	require.True(t, txn.IsCommitAdmissionRejected(err))
	require.False(t, appended)
	session, err := env.txnManager.GetSessionOfTxn(txnContext.TxnID)
	require.NoError(t, err)
	require.Equal(t, message.TxnStateRollbacked, session.State())
}

func TestPartialUpdateInterceptorRecordsTxnWriteAndMetaAfterAppend(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	meta := validCASMeta(100, 1)
	msg := newCASInsertMessage(t, []*schemapb.FieldData{int64PKFieldData(10)}, meta).
		WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: time.Second}).
		WithTimeTick(120)

	_, err := interceptor.DoAppend(context.Background(), msg, appendOK)
	require.NoError(t, err)
	txnState := interceptor.state.getTxn(1)
	require.Equal(t, primarykey.Keys{Kind: primarykey.KindInt64, Int64Values: []int64{10}}, txnState.pks)
	require.True(t, proto.Equal(meta, txnState.meta))
	require.EqualValues(t, 10, txnState.collectionID)
	require.EqualValues(t, 1, txnState.schemaVersion)
	require.True(t, txnState.casScopeSet)
}

func TestPartialUpdateInterceptorCollectsPKsAcrossInsertChunks(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	meta := validCASMeta(100, 1)

	for idx, pks := range [][]int64{{10}, {20, 30}} {
		msg := newCASInsertMessage(t, []*schemapb.FieldData{int64PKFieldData(pks...)}, meta).
			WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: time.Second}).
			WithTimeTick(uint64(120 + idx))
		_, err := interceptor.DoAppend(context.Background(), msg, appendOK)
		require.NoError(t, err)
	}

	txnState := interceptor.state.getTxn(1)
	require.Equal(t, primarykey.Keys{Kind: primarykey.KindInt64, Int64Values: []int64{10, 20, 30}}, txnState.pks)
	require.True(t, proto.Equal(meta, txnState.meta))
}

func TestPartialUpdateInterceptorPublishesConcurrentTxnBodies(t *testing.T) {
	for _, replicated := range []bool{false, true} {
		t.Run(map[bool]string{false: "ordinary", true: "replicated"}[replicated], func(t *testing.T) {
			interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
			txnContext := message.TxnContext{TxnID: 1, Keepalive: time.Second}
			interceptor.state.recordTxnBegin(txnContext.TxnID)
			bodies := make([]message.MutableMessage, 0, 3)
			for idx, pk := range []int64{10, 20, 30} {
				body := newDeleteMessage(&schemapb.IDs{
					IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{pk}}},
				}).WithTxnContext(txnContext).WithTimeTick(uint64(120 + idx))
				if replicated {
					body = body.WithReplicateHeader(newChainTestReplicateHeader(int64(idx+1), body.TimeTick()))
				}
				bodies = append(bodies, body)
			}

			var wg sync.WaitGroup
			errs := make(chan error, len(bodies))
			for _, body := range bodies {
				wg.Add(1)
				go func(body message.MutableMessage) {
					defer wg.Done()
					_, err := interceptor.DoAppend(context.Background(), body, appendOK)
					errs <- err
				}(body)
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				require.NoError(t, err)
			}

			commit := newCommitTxnMessage("v1", txnContext.TxnID, 130)
			if replicated {
				commit = commit.WithReplicateHeader(newChainTestReplicateHeader(4, commit.TimeTick()))
			}
			_, err := interceptor.DoAppend(context.Background(), commit, appendOK)
			require.NoError(t, err)
			for _, pk := range []int64{10, 20, 30} {
				requirePartialUpdateRetryable(t, interceptor.state.pkVersions.Verify("v1", []any{pk}, 129, 131))
			}
		})
	}
}

func TestPartialUpdateInterceptorCommitsCAS(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	appendCASTxnBody(t, interceptor, 1, validCASMeta(100, 1), 120, 10)
	commit := newCASCommitTxnMessage(t, "v1", 1, 130)

	_, err := interceptor.DoAppend(context.Background(), commit, appendOK)
	require.NoError(t, err)
	require.Nil(t, interceptor.state.getTxn(1))
	requirePartialUpdateRetryable(t, interceptor.state.pkVersions.VerifyTyped("v1", primarykey.Keys{Kind: primarykey.KindInt64, Int64Values: []int64{10}}, 129, 131))
}

func TestPartialUpdateInterceptorRejectsCommitWithoutTxnContext(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	commit := message.NewCommitTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{}).
		WithBody(&message.CommitTxnMessageBody{}).
		MustBuildMutable()

	_, err := interceptor.DoAppend(context.Background(), commit, appendOK)
	requireUnrecoverable(t, err)
}

func TestPartialUpdateInterceptorRejectsCASConflictBeforeAppend(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	appendCASTxnBody(t, interceptor, 1, validCASMeta(100, 1), 120, 10)
	interceptor.state.pkVersions.UpdateAll("v1", []any{int64(10)}, 125)
	called := false

	_, err := interceptor.DoAppend(context.Background(), newCASCommitTxnMessage(t, "v1", 1, 130), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		called = true
		return walimplstest.NewTestMessageID(1), nil
	})

	requirePartialUpdateRetryable(t, err)
	require.False(t, called)
	require.Nil(t, interceptor.state.getTxn(1))
}

func TestPartialUpdateInterceptorCommitAppendErrorDoesNotPublish(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	appendCASTxnBody(t, interceptor, 1, validCASMeta(100, 1), 120, 10)
	expectedErr := errors.New("append failed")

	_, err := interceptor.DoAppend(context.Background(), newCASCommitTxnMessage(t, "v1", 1, 130), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return nil, expectedErr
	})

	require.ErrorIs(t, err, expectedErr)
	require.Nil(t, interceptor.state.getTxn(1))
	require.NoError(t, interceptor.state.pkVersions.VerifyTyped("v1", primarykey.Keys{Kind: primarykey.KindInt64, Int64Values: []int64{10}}, 129, 131))
}

func TestPartialUpdateInterceptorRejectsMissingCommitMarker(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	appendCASTxnBody(t, interceptor, 1, validCASMeta(100, 1), 120, 10)
	called := false

	_, err := interceptor.DoAppend(context.Background(), newCommitTxnMessage("v1", 1, 130), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		called = true
		return walimplstest.NewTestMessageID(1), nil
	})

	requireUnrecoverable(t, err)
	require.False(t, called)
}

func TestPartialUpdateInterceptorPublishesOrdinaryTxn(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	interceptor.state.recordTxnBegin(1)
	body := newDeleteMessage(&schemapb.IDs{
		IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10}}},
	}).WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: time.Second}).WithTimeTick(120)
	_, err := interceptor.DoAppend(context.Background(), body, appendOK)
	require.NoError(t, err)

	_, err = interceptor.DoAppend(context.Background(), newCommitTxnMessage("v1", 1, 130), appendOK)
	require.NoError(t, err)
	requirePartialUpdateRetryable(t, interceptor.state.pkVersions.VerifyTyped("v1", primarykey.Keys{Kind: primarykey.KindInt64, Int64Values: []int64{10}}, 129, 131))
}

func TestPartialUpdateInterceptorRejectsOrdinaryTxnWithoutCompleteWriteSet(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	body := newDeleteMessage(&schemapb.IDs{
		IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10}}},
	}).WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: time.Second}).WithTimeTick(120)
	_, err := interceptor.DoAppend(context.Background(), body, appendOK)
	require.NoError(t, err)
	require.False(t, interceptor.state.getTxn(1).observedBegin)

	called := false
	_, err = interceptor.DoAppend(context.Background(), newCommitTxnMessage("v1", 1, 130), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		called = true
		return walimplstest.NewTestMessageID(1), nil
	})
	require.True(t, status.AsStreamingError(err).IsTxnExpired())
	require.False(t, called)
}

func TestPartialUpdateInterceptorRecoveredLocalCASRetries(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	msg := newCASInsertMessage(t, []*schemapb.FieldData{int64PKFieldData(10)}, validCASMeta(100, 1)).
		WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: time.Second}).
		WithTimeTick(120)
	_, err := interceptor.DoAppend(context.Background(), msg, appendOK)
	require.NoError(t, err)

	called := false
	_, err = interceptor.DoAppend(
		context.Background(),
		newCASCommitTxnMessage(t, "v1", 1, 130),
		func(context.Context, message.MutableMessage) (message.MessageID, error) {
			called = true
			return walimplstest.NewTestMessageID(1), nil
		},
	)
	requirePartialUpdateRetryable(t, err)
	require.True(t, txn.IsCommitAdmissionRejected(err))
	require.False(t, called)
}

// The source cluster already committed a replicated transaction, so its
// commit is admitted without a complete write set and fences the vchannel
// against every earlier local CAS read, for example after promotion.
func TestPartialUpdateInterceptorRecoveredReplicatedCASUsesVChannelFence(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 2})
	msg := newCASInsertMessage(t, []*schemapb.FieldData{int64PKFieldData(10)}, validCASMeta(100, 1)).
		WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: time.Second}).
		WithTimeTick(120)
	_, err := interceptor.DoAppend(context.Background(), msg, appendOK)
	require.NoError(t, err)

	commit := newCASCommitTxnMessage(t, "v1", 1, 130).
		WithReplicateHeader(newChainTestReplicateHeader(2, 130))
	_, err = interceptor.DoAppend(context.Background(), commit, appendOK)
	require.NoError(t, err)
	requirePartialUpdateRetryable(t, interceptor.state.incompleteTxnFences.Verify("v1", 129))
	require.NoError(t, interceptor.state.incompleteTxnFences.Verify("v1", 130))
}

// A BeginTxn that reuses a TxnID with a new session, as when CDC replays a
// replicated transaction from BeginTxn, starts an empty record owned by the new
// session. Cleanup of the earlier session leaves that record in place.
func TestPartialUpdatePrepareTxnBeginReplacesEarlierSessionRecord(t *testing.T) {
	env := newPartialUpdateChainTestEnv(t)
	state := env.partial.state
	begin := func() *txn.TxnSession {
		t.Helper()
		msg := message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").
			WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).
			MustBuildMutable().WithTimeTick(10).WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: message.TxnKeepaliveInfinite}).
			WithReplicateHeader(newChainTestReplicateHeader(10, 100))
		session, err := env.txnManager.BeginNewTxn(context.Background(), message.MustAsMutableBeginTxnMessageV2(msg))
		require.NoError(t, err)
		return session
	}
	earlier := begin()
	state.prepareTxnBegin(earlier)
	state.registerTxnCleanup(earlier, 1)
	state.recordTxnBegin(1)
	state.recordTxnWrites(1, []any{int64(10)})

	replay := begin()
	state.prepareTxnBegin(replay)
	fresh := state.getTxn(1)
	require.NotNil(t, fresh)
	require.Same(t, replay, fresh.session)
	require.False(t, fresh.observedBegin)
	require.Zero(t, fresh.pks.Len())
	require.False(t, fresh.cleanupRegistered)

	earlier.Cleanup()
	require.NotNil(t, state.getTxn(1), "cleanup of the earlier session must not remove the new record")
}

func TestPartialUpdateInterceptorReplicatedCASBypassesSourceTerm(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 2})
	appendCASTxnBody(t, interceptor, 1, validCASMeta(100, 1), 120, 10)
	commit := newCASCommitTxnMessage(t, "v1", 1, 130).WithReplicateHeader(&message.ReplicateHeader{
		ClusterID:              "primary",
		MessageID:              walimplstest.NewTestMessageID(10),
		LastConfirmedMessageID: walimplstest.NewTestMessageID(9),
		TimeTick:               130,
		VChannel:               "v1",
	})

	_, err := interceptor.DoAppend(context.Background(), commit, appendOK)
	require.NoError(t, err)
	requirePartialUpdateRetryable(t, interceptor.state.pkVersions.VerifyTyped("v1", primarykey.Keys{Kind: primarykey.KindInt64, Int64Values: []int64{10}}, 129, 131))
}

func TestPartialUpdateInterceptorRollbackCleansTxnState(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	appendCASTxnBody(t, interceptor, 1, validCASMeta(100, 1), 120, 10)
	rollback := message.NewRollbackTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.RollbackTxnMessageHeader{}).
		WithBody(&message.RollbackTxnMessageBody{}).
		MustBuildMutable().
		WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: time.Second}).
		WithTimeTick(130)

	_, err := interceptor.DoAppend(context.Background(), rollback, appendOK)
	require.NoError(t, err)
	require.Nil(t, interceptor.state.getTxn(1))
}

func TestPartialUpdateInterceptorRejectsMalformedCASBeforeAppend(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	msg := withRawPartialUpdateCAS(
		newInsertMessage([]*schemapb.FieldData{int64PKFieldData(10)}).
			WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: time.Second}).
			WithTimeTick(120),
		"bad-cas",
	)
	called := false

	_, err := interceptor.DoAppend(context.Background(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		called = true
		return walimplstest.NewTestMessageID(1), nil
	})

	requireUnrecoverable(t, err)
	require.False(t, called)
}

func TestPartialUpdateInterceptorRejectsNonTransactionalCAS(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	msg := newCASInsertMessage(t, []*schemapb.FieldData{int64PKFieldData(10)}, validCASMeta(100, 1)).WithTimeTick(120)

	_, err := interceptor.DoAppend(context.Background(), msg, appendOK)
	requireUnrecoverable(t, err)
}

func TestPartialUpdateInterceptorRejectsCASWithMissingPKField(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	msg := newCASInsertMessage(t, nil, validCASMeta(100, 1)).
		WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: time.Second}).
		WithTimeTick(120)

	_, err := interceptor.DoAppend(context.Background(), msg, appendOK)
	requireUnrecoverable(t, err)
}

func TestPartialUpdateInterceptorRejectsCASWithoutExplicitSchemaVersion(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	msg := newCASInsertMessage(t, []*schemapb.FieldData{int64PKFieldData(10)}, validCASMeta(100, 1)).
		WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: time.Second}).
		WithTimeTick(120)
	insertMsg := message.MustAsMutableInsertMessageV1(msg)
	header := insertMsg.Header()
	header.SchemaVersion = nil
	insertMsg.OverwriteHeader(header)

	_, err := interceptor.DoAppend(context.Background(), msg, appendOK)
	requireUnrecoverable(t, err)
}

func TestPartialUpdateInterceptorRejectsMalformedDeleteBody(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	msg := corruptMessageBody(newDeleteMessage(&schemapb.IDs{})).WithTimeTick(120)

	_, err := interceptor.DoAppend(context.Background(), msg, appendOK)
	requireUnrecoverable(t, err)
}

func TestPartialUpdateInterceptorUpdatesNonTxnDeletePKAfterAppend(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	msg := newDeleteMessage(&schemapb.IDs{
		IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10}}},
	}).WithTimeTick(120)

	_, err := interceptor.DoAppend(context.Background(), msg, appendOK)
	require.NoError(t, err)
	requirePartialUpdateRetryable(t, interceptor.state.pkVersions.VerifyTyped("v1", primarykey.Keys{Kind: primarykey.KindInt64, Int64Values: []int64{10}}, 119, 121))
}

func TestPartialUpdateInterceptorTimeTickAdvancesPKVersionRetention(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	now := time.Now()
	commitTS := tsoutil.ComposeTSByTime(now)
	advanceTS := tsoutil.ComposeTSByTime(now.Add(31 * time.Second))
	interceptor.state.pkVersions.UpdateAll("v1", []any{int64(10)}, commitTS)

	msg := streamingtimetick.NewTimeTickMsg(advanceTS, nil, 1, false)
	_, err := interceptor.DoAppend(context.Background(), msg, appendOK)
	require.NoError(t, err)

	size, withinCapacity := snapshotPKVersionIndex(interceptor.state.pkVersions)
	require.True(t, withinCapacity)
	require.Zero(t, size)
}

func TestPartialUpdateInterceptorCollectionFences(t *testing.T) {
	t.Run("truncate", func(t *testing.T) {
		interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
		_, err := interceptor.DoAppend(context.Background(), newTruncateCollectionMessage(10).WithTimeTick(120), appendOK)
		require.NoError(t, err)
		requirePartialUpdateRetryable(t, interceptor.state.fences.Verify("v1", 10, 119))
	})
	t.Run("drop collection", func(t *testing.T) {
		interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
		interceptor.state.pkVersions.UpdateAll("v1", []any{int64(10)}, 110)
		interceptor.state.pkVersions.UpdateAll("v2", []any{int64(20)}, 110)
		interceptor.state.incompleteTxnFences.Update("v1", 110)
		interceptor.state.incompleteTxnFences.Update("v2", 110)
		interceptor.state.fences.Update("v1", 10, 110)
		interceptor.state.fences.Update("v2", 20, 110)
		_, err := interceptor.DoAppend(context.Background(), newDropCollectionMessage(10).WithTimeTick(120), appendOK)
		require.NoError(t, err)

		_, loaded := interceptor.state.pkVersions.channels.Load("v1")
		require.False(t, loaded)
		_, loaded = interceptor.state.pkVersions.channels.Load("v2")
		require.True(t, loaded)
		require.Equal(t, versionIndexBudgetForEntries(1), interceptor.state.pkVersions.budget.used.Load())
		requirePartialUpdateRetryable(t, interceptor.state.pkVersions.VerifyTyped("v2", primarykey.Keys{Kind: primarykey.KindInt64, Int64Values: []int64{20}}, 109, 121))
		require.NoError(t, interceptor.state.incompleteTxnFences.Verify("v1", 109))
		requirePartialUpdateRetryable(t, interceptor.state.incompleteTxnFences.Verify("v2", 109))
		require.NoError(t, interceptor.state.fences.Verify("v1", 10, 109))
		requirePartialUpdateRetryable(t, interceptor.state.fences.Verify("v2", 20, 109))
	})
}

func TestPartialUpdateInterceptorKeepsStateWhenDropCollectionAppendFails(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	interceptor.state.pkVersions.UpdateAll("v1", []any{int64(10)}, 110)
	interceptor.state.incompleteTxnFences.Update("v1", 110)
	interceptor.state.fences.Update("v1", 10, 110)
	expectedErr := errors.New("append failed")

	_, err := interceptor.DoAppend(context.Background(), newDropCollectionMessage(10).WithTimeTick(120), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return nil, expectedErr
	})

	require.ErrorIs(t, err, expectedErr)
	_, loaded := interceptor.state.pkVersions.channels.Load("v1")
	require.True(t, loaded)
	require.Equal(t, versionIndexBudgetForEntries(1), interceptor.state.pkVersions.budget.used.Load())
	requirePartialUpdateRetryable(t, interceptor.state.pkVersions.VerifyTyped("v1", primarykey.Keys{Kind: primarykey.KindInt64, Int64Values: []int64{10}}, 109, 121))
	requirePartialUpdateRetryable(t, interceptor.state.incompleteTxnFences.Verify("v1", 109))
	requirePartialUpdateRetryable(t, interceptor.state.fences.Verify("v1", 10, 109))
}

func TestPartialUpdateInterceptorRejectsEmptyDropCollectionBeforeAppend(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	called := false

	_, err := interceptor.DoAppend(context.Background(), newDropCollectionMessage(0).WithTimeTick(120), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		called = true
		return walimplstest.NewTestMessageID(1), nil
	})

	requireUnrecoverable(t, err)
	require.False(t, called)
}

func TestPartialUpdateInterceptorExtractsOrdinaryInsertPKUsingDescriptor(t *testing.T) {
	schemaManager := &partialUpdateSchemaManagerTarget{}
	descriptor := shards.PrimaryKeyDescriptor{FieldID: 100, DataType: schemapb.DataType_Int64}
	m := mockey.Mock((*partialUpdateSchemaManagerTarget).GetPrimaryKeyDescriptor).Return(descriptor, nil).Build()
	defer m.UnPatch()
	interceptor := NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{
		ChannelInfo:  types.PChannelInfo{Name: "p1", Term: 1},
		ShardManager: schemaManager,
	}).(*appendInterceptor)

	_, err := interceptor.DoAppend(
		context.Background(),
		newInsertMessage([]*schemapb.FieldData{int64PKFieldData(10)}).WithTimeTick(120),
		appendOK,
	)
	require.NoError(t, err)
	requirePartialUpdateRetryable(t, interceptor.state.pkVersions.VerifyTyped("v1", primarykey.Keys{Kind: primarykey.KindInt64, Int64Values: []int64{10}}, 119, 121))
}

func TestPartialUpdateInterceptorRejectsVersionlessInsertWithoutSchema(t *testing.T) {
	interceptor := NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{
		ChannelInfo: types.PChannelInfo{Name: "p1", Term: 1},
		ShardManager: &partialUpdateSchemaManagerTarget{primaryKeyDescriptorGetter: &staticPrimaryKeyDescriptorGetter{
			err: shards.ErrCollectionSchemaNotFound,
		}},
	}).(*appendInterceptor)
	msg := withoutSchemaVersion(newInsertMessage([]*schemapb.FieldData{int64PKFieldData(10)}))
	called := false

	_, err := interceptor.DoAppend(context.Background(), msg.WithTimeTick(120), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		called = true
		return walimplstest.NewTestMessageID(1), nil
	})

	requireUnrecoverable(t, err)
	require.Contains(t, err.Error(), "schema not provided by create collection message")
	require.False(t, called)
	require.NoError(t, interceptor.state.fences.Verify("v1", 10, 119), "a rejected insert must not publish a collection fence")
	require.NoError(t, interceptor.state.pkVersions.VerifyTyped("v1", primarykey.Keys{Kind: primarykey.KindInt64, Int64Values: []int64{10}}, 119, 121))
}

func TestPartialUpdateInterceptorExtractsPKRegardlessOfSchemaVersion(t *testing.T) {
	interceptor := NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{
		ChannelInfo:  types.PChannelInfo{Name: "p1", Term: 1},
		ShardManager: &partialUpdateSchemaManagerTarget{primaryKeyDescriptorGetter: currentSchemaDescriptorGetter{}},
	}).(*appendInterceptor)

	_, err := interceptor.DoAppend(
		context.Background(),
		newInsertMessage([]*schemapb.FieldData{int64PKFieldData(10)}).WithTimeTick(120),
		appendOK,
	)
	require.NoError(t, err)
	requirePartialUpdateRetryable(t, interceptor.state.pkVersions.VerifyTyped("v1", primarykey.Keys{Kind: primarykey.KindInt64, Int64Values: []int64{10}}, 119, 121))
}

// PK extraction no longer compares schema versions; the shard interceptor
// after it still rejects an insert whose version differs from the schema.
func TestPartialUpdateChainShardInterceptorRejectsSchemaVersionMismatch(t *testing.T) {
	newShardManager := func(txnManager *txn.TxnManager) shards.ShardManager {
		shardManager := shards.RecoverShardManager(&shards.ShardManagerRecoverParam{
			ChannelInfo: types.PChannelInfo{Name: "p1", Term: 1},
			WAL:         syncutil.NewFuture[wal.WAL](),
			InitialRecoverSnapshot: &recovery.RecoverySnapshot{
				WritePathRecovery: &moduleapi.WritePathRecoveryModuleSnapshot{
					VChannels: map[string]moduleapi.VChannelWritePathRecoveryState{"v1": {
						VChannel:     "v1",
						CollectionID: 10,
						Schema: &schemapb.CollectionSchema{Version: 2, Fields: []*schemapb.FieldSchema{{
							FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true,
						}}},
					}},
					GrowingSegments: map[int64]moduleapi.SegmentWritePathRecoveryState{},
				},
				Checkpoint: &recovery.WALCheckpoint{TimeTick: 1},
			},
			TxnManager: txnManager,
		})
		t.Cleanup(shardManager.Close)
		return shardManager
	}
	env := newPartialUpdateChainTestEnvWithShardManager(context.Background(), t, nil, newShardManager, true)
	getter := &recordingDescriptorGetter{primaryKeyDescriptorGetter: env.partial.pkDescriptorGetter}
	env.partial.pkDescriptorGetter = getter
	appended := false

	// newInsertMessage carries schema version 1; the shard holds version 2.
	_, err := env.append(newInsertMessage([]*schemapb.FieldData{int64PKFieldData(10)}),
		func(context.Context, message.MutableMessage) (message.MessageID, error) {
			appended = true
			return env.nextMessageID(), nil
		})

	require.Error(t, err)
	require.True(t, status.AsStreamingError(err).IsSchemaVersionMismatch(), "unexpected error: %v", err)
	require.False(t, appended)
	require.Equal(t, []int32{latestCollectionSchemaVersion}, getter.versions)
	require.Equal(t, []error{nil}, getter.errs, "PK extraction must succeed before the shard check")
	requireTestRowLocksAvailable(t, env.partial.state.rowLocks, "v1", 10)
}

type recordingDescriptorGetter struct {
	primaryKeyDescriptorGetter
	versions []int32
	errs     []error
}

func (g *recordingDescriptorGetter) GetPrimaryKeyDescriptor(collectionID int64, schemaVersion int32) (shards.PrimaryKeyDescriptor, error) {
	descriptor, err := g.primaryKeyDescriptorGetter.GetPrimaryKeyDescriptor(collectionID, schemaVersion)
	g.versions = append(g.versions, schemaVersion)
	g.errs = append(g.errs, err)
	return descriptor, err
}

func TestPartialUpdateInterceptorRejectsTxnCASAttemptMismatchBeforeAppend(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	require.NoError(t, interceptor.state.recordTxnCAS(1, validCASMeta(100, 1), casInsertScope{
		collectionID:  10,
		schemaVersion: 1,
	}))
	msg := newCASInsertMessage(t, []*schemapb.FieldData{int64PKFieldData(20)}, validCASMeta(101, 1)).
		WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: time.Second}).
		WithTimeTick(120)
	called := false

	_, err := interceptor.DoAppend(context.Background(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		called = true
		return walimplstest.NewTestMessageID(1), nil
	})

	requireUnrecoverable(t, err)
	require.False(t, called)
}

func TestPKUpdateBodyDirectWAL(t *testing.T) {
	paramtable.Init()
	for _, enable := range []bool{false, true} {
		t.Run("cas="+strconv.FormatBool(enable), func(t *testing.T) {
			params := paramtable.Get()
			gate := &params.StreamingCfg.PartialUpdateEnableCAS
			old := gate.SwapTempValue(strconv.FormatBool(enable))
			defer gate.SwapTempValue(old)
			manager := mock_shards.NewMockShardManager(t)
			manager.EXPECT().SplitState("p1_10v0").Return(splitstate.State{}).Maybe()
			manager.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(7), nil).Maybe()
			env := newPartialUpdateChainTestEnvWithShardManager(t.Context(), t, nil, func(*txn.TxnManager) shards.ShardManager { return manager }, true)
			require.Equal(t, enable, env.partial.enableCAS)
			for _, replicated := range []bool{false, true} {
				for _, name := range []string{"empty-assignments", "missing-literal", "empty-literal", "false-null", "empty-pks", "nil-pks", "corrupt", "empty-scalar", "empty-array", "nil-block", "valid-null", "valid-scalar", "valid-array"} {
					t.Run("replicated="+strconv.FormatBool(replicated)+"/"+name, func(t *testing.T) {
						a := &messagespb.UpdateAssignment{FieldId: 101, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}}
						body := &message.UpdateMessageBody{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{77}}}}, Assignments: []*messagespb.UpdateAssignment{a}}
						valid := false
						switch name {
						case "empty-assignments":
							body.Assignments = nil
						case "missing-literal":
							a.Literal = nil
						case "empty-literal":
							a.Literal.Value = nil
						case "false-null":
							a.Literal.Value = &schemapb.UpdateLiteral_SetNull{SetNull: false}
						case "empty-pks":
							body.PrimaryKeys.GetIntId().Data = nil
						case "nil-pks":
							body.PrimaryKeys = nil
						case "empty-scalar":
							a.Literal.Value = &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{}}
						case "empty-array":
							a.Literal.Value = &schemapb.UpdateLiteral_ArrayValue{ArrayValue: &schemapb.ScalarField{}}
						case "nil-block":
							body.Assignments = append(body.Assignments, nil)
						case "valid-null":
							valid = true
						case "valid-scalar":
							valid = true
							a.Literal.Value = &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 0}}}
						case "valid-array":
							valid = true
							a.Literal.Value = &schemapb.UpdateLiteral_ArrayValue{ArrayValue: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{}}}}
							body.PrimaryKeys = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"a"}}}}
						}
						header := &message.UpdateMessageHeader{CollectionId: 10, SchemaVersion: proto.Int32(7), PartitionId: -1}
						msg := message.NewUpdateMessageBuilderV2().WithVChannel("p1_10v0").WithHeader(header).WithBody(body).MustBuildMutable()
						if name == "corrupt" {
							msg = message.WithTestMessageBody(msg, []byte{0xff})
						}
						if replicated {
							msg.WithReplicateHeader(newChainTestReplicateHeader(1, 100))
						}
						calls := 0
						_, err := env.append(msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
							calls++
							return env.nextMessageID(), nil
						})
						if valid {
							require.NoError(t, err)
							require.Equal(t, 1, calls)
						} else {
							require.Zero(t, calls)
							require.Error(t, err)
							require.True(t, status.AsStreamingError(err).IsUnrecoverable(), err)
						}
					})
				}
			}
		})
	}
}

func TestUpdateBodyDecodedOncePerAppend(t *testing.T) {
	const channel = "p1_10v0"
	manager := mock_shards.NewMockShardManager(t)
	manager.EXPECT().SplitState(channel).Return(splitstate.State{}).Maybe()
	manager.EXPECT().CheckIfCollectionSchemaVersionMatch(&message.InsertMessageHeader{
		CollectionId: 10, SchemaVersion: proto.Int32(7),
	}).Return(int32(7), nil).Times(3)
	manager.EXPECT().CheckIfPartitionExists(shards.PartitionUniqueKey{CollectionID: 10, PartitionID: 20}).Return(nil).Once()
	env := newPartialUpdateChainTestEnvWithShardManager(t.Context(), t, nil, func(*txn.TxnManager) shards.ShardManager {
		return manager
	}, true)

	var decodes atomic.Int32
	var unmarshal func([]byte, proto.Message) error
	patch := mockey.Mock(proto.Unmarshal).Origin(&unmarshal).To(func(data []byte, dst proto.Message) error {
		if _, ok := dst.(*message.UpdateMessageBody); ok {
			decodes.Add(1)
		}
		return unmarshal(data, dst)
	}).Build()
	defer patch.UnPatch()

	for _, tc := range []struct {
		name        string
		pk          int64
		txn         bool
		replicated  bool
		partitionID int64
	}{
		{name: "ordinary", pk: 7, partitionID: -1},
		{name: "transaction", pk: 9, txn: true, partitionID: 20},
		{name: "replicated", pk: 11, replicated: true, partitionID: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := &message.UpdateMessageHeader{CollectionId: 10, SchemaVersion: proto.Int32(7), PartitionId: tc.partitionID}
			body := &message.UpdateMessageBody{
				PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{tc.pk}}}},
				Assignments: []*messagespb.UpdateAssignment{{FieldId: 101, Literal: &schemapb.UpdateLiteral{
					Value: &schemapb.UpdateLiteral_SetNull{SetNull: true},
				}}},
			}
			msg := message.NewUpdateMessageBuilderV2().WithVChannel(channel).WithHeader(header).WithBody(body).MustBuildMutable()
			if tc.replicated {
				msg.WithReplicateHeader(newChainTestReplicateHeader(1, 100))
			}
			if tc.txn {
				begin := message.NewBeginTxnMessageBuilderV2().WithVChannel(channel).
					WithHeader(&message.BeginTxnMessageHeader{KeepaliveMilliseconds: time.Second.Milliseconds()}).
					WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable()
				result, err := env.append(begin, nil)
				require.NoError(t, err)
				msg = msg.WithTxnContext(*result.TxnCtx)
			}
			before := decodes.Load()
			_, err := env.append(msg, nil)
			require.NoError(t, err)
			if tc.txn {
				require.False(t, env.hasPKVersionAfter(channel, tc.pk, 0))
				_, err = env.append(newCommitTxnMessage(channel, msg.TxnContext().TxnID, 0), nil)
				require.NoError(t, err)
			}
			require.True(t, env.hasPKVersionAfter(channel, tc.pk, 0))
			require.EqualValues(t, 1, decodes.Load()-before)
		})
	}
}

type partialUpdateChainTestEnv struct {
	buildParam   *interceptors.InterceptorBuildParam
	chain        interceptors.InterceptorWithReady
	partial      *appendInterceptor
	txnManager   *txn.TxnManager
	writeMetrics *metricsutil.WriteMetrics
	nextID       atomic.Int64
}

func newPartialUpdateChainTestEnv(t *testing.T) *partialUpdateChainTestEnv {
	return newPartialUpdateChainTestEnvWithBuilders(t, nil)
}

func newPartialUpdateChainTestEnvWithRecoveredTxn(t *testing.T, cas bool) *partialUpdateChainTestEnv {
	t.Helper()
	txnContext := message.TxnContext{TxnID: 1, Keepalive: message.TxnKeepaliveInfinite}
	begin := message.NewBeginTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().
		WithTxnContext(txnContext).
		WithTimeTick(10)
	beginID := walimplstest.NewTestMessageID(10)
	builder := message.NewImmutableTxnMessageBuilder(
		message.MustAsImmutableBeginTxnMessageV2(begin.IntoImmutableMessage(beginID)),
	)

	var body message.MutableMessage
	if cas {
		body = newCASInsertMessage(t, []*schemapb.FieldData{int64PKFieldData(10)}, validCASMeta(5, 1))
	} else {
		body = newDeleteMessage(&schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10}}},
		})
	}
	body = body.WithTxnContext(txnContext).WithTimeTick(11)
	builder.Add(body.IntoImmutableMessage(walimplstest.NewTestMessageID(11)))
	return newPartialUpdateChainTestEnvWithBuilders(t, map[message.TxnID]*message.ImmutableTxnMessageBuilder{
		txnContext.TxnID: builder,
	})
}

func newPartialUpdateChainTestEnvWithBuilders(
	t *testing.T,
	builders map[message.TxnID]*message.ImmutableTxnMessageBuilder,
) *partialUpdateChainTestEnv {
	t.Helper()
	return newPartialUpdateChainTestEnvWithBuildersAndGetter(t, builders, &staticPrimaryKeyDescriptorGetter{
		descriptor: shards.PrimaryKeyDescriptor{FieldID: 100, DataType: schemapb.DataType_Int64},
	})
}

func newPartialUpdateChainTestEnvWithBuildersAndGetter(
	t *testing.T,
	builders map[message.TxnID]*message.ImmutableTxnMessageBuilder,
	getter primaryKeyDescriptorGetter,
) *partialUpdateChainTestEnv {
	t.Helper()
	return newPartialUpdateChainTestEnvWithBuildersGetterAndContext(context.Background(), t, builders, getter)
}

func newPartialUpdateChainTestEnvWithBuildersGetterAndContext(
	ctx context.Context,
	t *testing.T,
	builders map[message.TxnID]*message.ImmutableTxnMessageBuilder,
	getter primaryKeyDescriptorGetter,
) *partialUpdateChainTestEnv {
	t.Helper()
	return newPartialUpdateChainTestEnvWithShardManager(ctx, t, builders, func(*txn.TxnManager) shards.ShardManager {
		return &partialUpdateSchemaManagerTarget{primaryKeyDescriptorGetter: getter}
	}, false)
}

// newPartialUpdateChainTestEnvWithShardManager places the shard interceptor
// before partialupdate, as the production chain does, when withShard is set.
func newPartialUpdateChainTestEnvWithShardManager(
	ctx context.Context,
	t *testing.T,
	builders map[message.TxnID]*message.ImmutableTxnMessageBuilder,
	newShardManager func(*txn.TxnManager) shards.ShardManager,
	withShard bool,
) *partialUpdateChainTestEnv {
	t.Helper()
	paramtable.Init()
	resource.InitForTest(t)

	channel := types.PChannelInfo{Name: "p1", Term: 1}
	lastConfirmed := walimplstest.NewTestMessageID(0)
	lastTimeTick := streamingtimetick.NewTimeTickMsg(1, lastConfirmed, 0, true).
		IntoImmutableMessage(lastConfirmed)
	txnManager := txn.NewTxnManager(channel, builders)
	if len(builders) == 0 {
		<-txnManager.RecoverDone()
	}
	scannerMetrics := metricsutil.NewScanMetrics(channel).NewScannerMetrics()
	t.Cleanup(scannerMetrics.Close)
	txnBuffer := utility.NewTxnBuffer(resource.Resource().Logger(), scannerMetrics)
	for _, builder := range builders {
		begin, body := builder.Messages()
		messages := append([]message.ImmutableMessage{begin}, body...)
		lastTS := begin.TimeTick()
		if len(body) > 0 {
			lastTS = body[len(body)-1].TimeTick()
		}
		txnBuffer.HandleImmutableMessages(messages, lastTS)
	}
	param := &interceptors.InterceptorBuildParam{
		InitialRecoverSnapshot: &recovery.RecoverySnapshot{TxnBuffer: txnBuffer},
		Context:                ctx,
		ChannelInfo:            channel,
		WAL:                    syncutil.NewFuture[wal.WAL](),
		LastTimeTickMessage:    lastTimeTick,
		LastConfirmedMessageID: lastConfirmed,
		MVCCManager:            mvcc.NewMVCCManager(lastTimeTick.TimeTick()),
		TxnManager:             txnManager,
		ShardManager:           newShardManager(txnManager),
	}
	partial := NewInterceptorBuilder().Build(param).(*appendInterceptor)
	// Give each test its own row-lock manager, so a lock leaked by a failing
	// test cannot block later tests on the same vchannel.
	partial.state.rowLocks = newRowLockManager()
	chained := []interceptors.Interceptor{
		lockinterceptor.NewInterceptorBuilder().Build(param),
		streamingtimetick.NewInterceptorBuilder().Build(param),
	}
	if withShard {
		chained = append(chained, shard.NewInterceptorBuilder().Build(param))
	}
	chain := interceptors.NewChainedInterceptor(append(chained, partial)...)
	writeMetrics := metricsutil.NewWriteMetrics(channel, message.WALNameRocksmq)
	t.Cleanup(writeMetrics.Close)
	t.Cleanup(chain.Close)
	return &partialUpdateChainTestEnv{
		buildParam:   param,
		chain:        chain,
		partial:      partial,
		txnManager:   txnManager,
		writeMetrics: writeMetrics,
	}
}

func (e *partialUpdateChainTestEnv) append(
	msg message.MutableMessage,
	appendOp interceptors.Append,
) (*utility.ExtraAppendResult, error) {
	if appendOp == nil {
		appendOp = func(context.Context, message.MutableMessage) (message.MessageID, error) {
			return e.nextMessageID(), nil
		}
	}
	extra := &utility.ExtraAppendResult{}
	ctx := utility.WithExtraAppendResult(context.Background(), extra)
	ctx = utility.WithAppendMetricsContext(ctx, e.writeMetrics.StartAppend(msg))
	_, err := e.chain.DoAppend(ctx, msg, appendOp)
	return extra, err
}

func (e *partialUpdateChainTestEnv) allocateReadTS(t *testing.T) uint64 {
	t.Helper()
	readTS, err := resource.Resource().TSOAllocator().Allocate(context.Background())
	require.NoError(t, err)
	return readTS
}

func (e *partialUpdateChainTestEnv) prepareCASTxn(t *testing.T, readTS uint64, pks ...int64) message.TxnContext {
	t.Helper()
	begin := message.NewBeginTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{KeepaliveMilliseconds: time.Second.Milliseconds()}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable()
	result, err := e.append(begin, nil)
	require.NoError(t, err)
	require.NotNil(t, result.TxnCtx)

	body := newCASInsertMessage(t, []*schemapb.FieldData{int64PKFieldData(pks...)}, validCASMeta(readTS, 1)).
		WithTxnContext(*result.TxnCtx)
	_, err = e.append(body, nil)
	require.NoError(t, err)
	return *result.TxnCtx
}

func (e *partialUpdateChainTestEnv) nextMessageID() message.MessageID {
	return walimplstest.NewTestMessageID(e.nextID.Add(1))
}

func (e *partialUpdateChainTestEnv) hasPKVersionAfter(vchannel string, pk int64, readTS uint64) bool {
	channel := e.partial.state.pkVersions.channel(vchannel)
	channel.mu.Lock()
	defer channel.mu.Unlock()
	entry := channel.int64Versions[pk]
	return entry != nil && entry.commitTS > readTS
}

func newChainTestCASCommit(t *testing.T, txnContext message.TxnContext) message.MutableMessage {
	t.Helper()
	commit := message.NewCommitTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{}).
		WithBody(&message.CommitTxnMessageBody{}).
		MustBuildMutable().
		WithTxnContext(txnContext)
	require.NoError(t, message.MarkPartialUpdateCASCommit(commit))
	return commit
}

func newChainTestReplicateHeader(id int64, timetick uint64) *message.ReplicateHeader {
	msgID := walimplstest.NewTestMessageID(id)
	return &message.ReplicateHeader{
		ClusterID:              "primary",
		MessageID:              msgID,
		LastConfirmedMessageID: msgID,
		TimeTick:               timetick,
		VChannel:               "v1",
	}
}

func appendCASTxnBody(
	t *testing.T,
	interceptor *appendInterceptor,
	txnID message.TxnID,
	meta *messagespb.PartialUpdateCAS,
	timetick uint64,
	pks ...int64,
) {
	t.Helper()
	interceptor.state.recordTxnBegin(txnID)
	msg := newCASInsertMessage(t, []*schemapb.FieldData{int64PKFieldData(pks...)}, meta).
		WithTxnContext(message.TxnContext{TxnID: txnID, Keepalive: time.Second}).
		WithTimeTick(timetick)
	_, err := interceptor.DoAppend(context.Background(), msg, appendOK)
	require.NoError(t, err)
}

func newTestAppendInterceptor(channel types.PChannelInfo) *appendInterceptor {
	state := newPartialUpdateState(30*time.Second, versionIndexBudgetForEntries(100))
	state.channel = channel
	state.historyStartTs = 1
	return &appendInterceptor{
		enableCAS: true,
		state:     state,
		pkDescriptorGetter: &staticPrimaryKeyDescriptorGetter{
			descriptor: shards.PrimaryKeyDescriptor{
				FieldID:  100,
				DataType: schemapb.DataType_Int64,
			},
		},
	}
}

func TestPartialUpdateBuilderReestablishesHistoryOnReopen(t *testing.T) {
	paramtable.Init()
	builder := NewInterceptorBuilder()
	for _, floor := range []uint64{90, 110} {
		firstTick := streamingtimetick.NewTimeTickMsg(floor, walimplstest.NewTestMessageID(0), 0, true).
			IntoImmutableMessage(walimplstest.NewTestMessageID(1))
		interceptor := builder.Build(&interceptors.InterceptorBuildParam{
			ChannelInfo:         types.PChannelInfo{Name: "p1", Term: 2},
			LastTimeTickMessage: firstTick,
		}).(*appendInterceptor)
		require.Equal(t, floor, interceptor.state.historyStartTs)
		interceptor.state.recordTxnBegin(1)
		require.NoError(t, interceptor.state.recordTxnCAS(1, validCASMeta(100, 2), validCASScope()))
		interceptor.state.recordTxnWrites(1, []any{int64(10)})
		appended := false
		_, err := interceptor.DoAppend(context.Background(), newCASCommitTxnMessage(t, "v1", 1, 120),
			func(context.Context, message.MutableMessage) (message.MessageID, error) {
				appended = true
				return walimplstest.NewTestMessageID(2), nil
			})
		if floor > 100 {
			requirePartialUpdateRetryable(t, err)
			require.True(t, txn.IsCommitAdmissionRejected(err))
			require.False(t, appended)
		} else {
			require.NoError(t, err)
			require.True(t, appended)
		}
		interceptor.Close()
	}
}

func appendOK(context.Context, message.MutableMessage) (message.MessageID, error) {
	return walimplstest.NewTestMessageID(1), nil
}

func newCASInsertMessage(
	t *testing.T,
	fields []*schemapb.FieldData,
	meta *messagespb.PartialUpdateCAS,
) message.MutableMessage {
	t.Helper()
	schemaVersion := int32(1)
	builder := message.NewInsertMessageBuilderV1().
		WithVChannel("v1").
		WithHeader(&message.InsertMessageHeader{
			CollectionId:  10,
			SchemaVersion: &schemaVersion,
		}).
		WithBody(&msgpb.InsertRequest{FieldsData: fields})
	encoded, err := message.EncodeProto(meta)
	require.NoError(t, err)
	return withRawPartialUpdateCAS(builder.MustBuildMutable(), encoded)
}

type partialUpdateSchemaManagerTarget struct {
	shards.ShardManager
	primaryKeyDescriptorGetter
}

func (t *partialUpdateSchemaManagerTarget) SplitState(vc string) splitstate.State {
	if t != nil && t.ShardManager != nil {
		return t.ShardManager.SplitState(vc)
	}
	return splitstate.State{}
}

func withRawPartialUpdateCAS(msg message.MutableMessage, raw string) message.MutableMessage {
	insertMsg := message.MustAsMutableInsertMessageV1(msg)
	body := insertMsg.MustBody()
	if body.Base == nil {
		body.Base = &commonpb.MsgBase{}
	}
	if body.Base.Properties == nil {
		body.Base.Properties = make(map[string]string)
	}
	body.Base.Properties["_puc"] = raw
	insertMsg.OverwriteBody(body)

	props := make(map[string]string, len(msg.Properties().ToRawMap())+1)
	for key, value := range msg.Properties().ToRawMap() {
		props[key] = value
	}
	props["_puc"] = ""
	return message.NewMutableMessageBeforeAppend(msg.IntoMessageProto().Payload, props)
}

func TestPartialUpdateDisabledBypassesCASAdmission(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	interceptor.enableCAS = false
	defer interceptor.Close()
	// No runtime proof exists: enabled CAS would reject this commit.
	msg := newCASCommitTxnMessage(t, "v1", 1, 120)
	id := walimplstest.NewTestMessageID(2)
	failure := errors.New("backend failure")
	for _, backendErr := range []error{nil, failure} {
		gotID, err := interceptor.DoAppend(context.Background(), msg,
			func(_ context.Context, got message.MutableMessage) (message.MessageID, error) {
				require.Same(t, msg, got)
				return id, backendErr
			})
		require.Equal(t, id, gotID)
		require.Equal(t, backendErr, err)
		require.Empty(t, interceptor.state.txns)
	}
}

func TestPartialUpdateInterceptorCachesCASConfig(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	key := params.StreamingCfg.PartialUpdateEnableCAS.Key
	old := params.StreamingCfg.PartialUpdateEnableCAS.GetValue()
	defer params.Save(key, old)
	builder := NewInterceptorBuilder()
	for _, value := range []string{"true", "false"} {
		require.NoError(t, params.Save(key, value))
		interceptor := builder.Build(&interceptors.InterceptorBuildParam{}).(*appendInterceptor)
		next := "true"
		if value == "true" {
			next = "false"
		}
		require.NoError(t, params.Save(key, next))
		require.Equal(t, value == "true", interceptor.enableCAS)
		interceptor.Close()
	}
}

func TestPartialUpdateDisabledChainAllowsStaleCASCommits(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	key := params.StreamingCfg.PartialUpdateEnableCAS.Key
	old := params.StreamingCfg.PartialUpdateEnableCAS.GetValue()
	require.NoError(t, params.Save(key, "false"))
	defer params.Save(key, old)
	env := newPartialUpdateChainTestEnv(t)
	readTS := env.allocateReadTS(t)
	first := newChainTestCASCommit(t, env.prepareCASTxn(t, readTS, 10))
	second := newChainTestCASCommit(t, env.prepareCASTxn(t, readTS, 10))
	entered := make(chan struct{})
	release := make(chan struct{})
	firstDone := make(chan error, 1)
	go func() {
		_, err := env.append(first, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			close(entered)
			<-release
			return env.nextMessageID(), nil
		})
		firstDone <- err
	}()
	<-entered
	secondDone := make(chan error, 1)
	go func() {
		_, err := env.append(second, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			return env.nextMessageID(), nil
		})
		secondDone <- err
	}()
	select {
	case err := <-secondDone:
		close(release)
		require.NoError(t, <-firstDone)
		require.NoError(t, err)
	case <-time.After(time.Second):
		close(release)
		<-firstDone
		<-secondDone
		t.Fatal("disabled CAS commits were serialized")
	}
	require.Empty(t, env.partial.state.txns)
}

func TestSwitchShardSplitRecordsTargetHistoryStartOnlyForTargets(t *testing.T) {
	interceptor := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	defer interceptor.Close()

	const (
		src   = "p0_10v0"
		t1    = "p1_10v1"
		t2    = "p2_10v2"
		cchan = "p1_vcchan"
	)

	buildSwitch := func(vc string, tt uint64) message.MutableMessage {
		return message.NewSwitchShardSplitMessageBuilderV2().
			WithVChannel(vc).
			WithHeader(&message.SwitchShardSplitMessageHeader{
				CollectionId:    10,
				SplitTaskId:     42,
				SourceVchannel:  src,
				TargetVchannels: []string{t1, t2},
				SwitchTimeTick:  100,
			}).
			WithBody(&message.SwitchShardSplitMessageBody{}).
			MustBuildMutable().
			WithTimeTick(tt)
	}
	appendOK := func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return walimplstest.NewTestMessageID(1), nil
	}

	// SourceVchannel and CChannel must NOT record targetHistoryStart.
	_, err := interceptor.DoAppend(t.Context(), buildSwitch(src, 100), appendOK)
	require.NoError(t, err)
	require.NoError(t, interceptor.state.targetHistoryStart.Verify(src, 50))

	_, err = interceptor.DoAppend(t.Context(), buildSwitch(cchan, 105), appendOK)
	require.NoError(t, err)
	require.NoError(t, interceptor.state.targetHistoryStart.Verify(cchan, 50))

	// TargetVchannel MUST record targetHistoryStart at msg.TimeTick() (110).
	_, err = interceptor.DoAppend(t.Context(), buildSwitch(t1, 110), appendOK)
	require.NoError(t, err)
	require.Error(t, interceptor.state.targetHistoryStart.Verify(t1, 109))
	require.NoError(t, interceptor.state.targetHistoryStart.Verify(t1, 110))
}
