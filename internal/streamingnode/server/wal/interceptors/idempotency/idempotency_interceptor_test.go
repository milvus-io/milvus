package idempotency

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/replicate/mock_replicates"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	idempotencyutils "github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/idempotency/utils"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/replicate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/replicate/replicates"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/mocks/mock_kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func testWindow(t *testing.T, impl *idempotencyInterceptor, vc string) *Window {
	w := impl.cache.acquireWindow(vc)
	t.Cleanup(w.release)
	return w
}

func newInterceptor(config WindowConfig) *idempotencyInterceptor {
	return newIdempotencyInterceptor(config)
}

func TestInterceptorDuplicateDoesNotAppend(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	msg := newIdempotentInsertMessage(t, "v1", "key-1")

	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	appendCount := 0
	firstID := newTestMessageID(10)
	firstLastConfirmed := newTestMessageID(9)
	msgID, err := interceptor.DoAppend(ctx, msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, firstLastConfirmed)
		return firstID, nil
	})
	require.NoError(t, err)
	require.True(t, firstID.EQ(msgID))
	require.Equal(t, 1, appendCount)

	ctx = utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	duplicateID, err := interceptor.DoAppend(ctx, msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		return newTestMessageID(11), nil
	})
	require.NoError(t, err)
	require.True(t, firstID.EQ(duplicateID))
	require.Equal(t, 1, appendCount)

	extra := utility.GetExtraAppendResult(ctx)
	require.Equal(t, uint64(100), extra.TimeTick)
	// A duplicate answers with exactly what the first append answered, including
	// the original last-confirmed position: the store records it, so nothing has
	// to be substituted.
	require.True(t, firstLastConfirmed.EQ(extra.LastConfirmedMessageID))
}

// withTestReplicateHeader marks msg as replicated from another cluster, the way
// the replicate stream server does before appending to the local WAL.
func withTestReplicateHeader(msg message.MutableMessage) message.MutableMessage {
	return msg.WithReplicateHeader(&message.ReplicateHeader{
		ClusterID:              "source-cluster",
		MessageID:              newTestMessageID(1),
		LastConfirmedMessageID: newTestMessageID(1),
		TimeTick:               1,
		VChannel:               "v1",
	})
}

func TestInterceptorBypassesReplicatedInsert(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})

	// Seed the window: a native owner append records key-1.
	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	appendCount := 0
	_, err := interceptor.DoAppend(ctx, newIdempotentInsertMessage(t, "v1", "key-1"), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(10), nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, appendCount)

	// A replicated insert carrying the SAME key must bypass the window and reach
	// the WAL: the key belongs to the source cluster's history, and deduplicating
	// it locally would silently drop the replicated write.
	replicatedID := newTestMessageID(11)
	ctx = utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	msgID, err := interceptor.DoAppend(ctx, withTestReplicateHeader(newIdempotentInsertMessage(t, "v1", "key-1")), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		return replicatedID, nil
	})
	require.NoError(t, err)
	require.True(t, replicatedID.EQ(msgID))
	require.Equal(t, 2, appendCount)
}

// A replicated insert is recorded after it lands, so a client retry on this
// cluster after a promotion answers with the source cluster's primary keys
// instead of appending a second copy.
func TestInterceptorRecordsReplicatedInsert(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	insertResult := &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0, 1},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{100, 101}}},
		},
	}

	appendCount := 0
	replicatedID := newTestMessageID(12)
	replicatedLastConfirmed := newTestMessageID(11)
	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err := interceptor.DoAppend(ctx, withTestReplicateHeader(newIdempotentInsertMessageWithInsertResult(t, "v1", "key-2", insertResult)), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		utility.ReplaceAppendResultTimeTick(ctx, 200)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, replicatedLastConfirmed)
		return replicatedID, nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, appendCount)

	ctx = utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	msgID, err := interceptor.DoAppend(ctx, newIdempotentInsertMessage(t, "v1", "key-2"), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		return newTestMessageID(13), nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, appendCount)
	require.True(t, replicatedID.EQ(msgID))

	extra := utility.GetExtraAppendResult(ctx)
	require.Equal(t, uint64(200), extra.TimeTick)
	require.True(t, replicatedLastConfirmed.EQ(extra.LastConfirmedMessageID))
	require.True(t, proto.Equal(insertResult, extra.Extra.(*messagespb.IdempotentInsertResult)))
}

// A replicated insert whose key the window already holds replaces the entry:
// the source evicted the key and a client legally reused it, so the newer
// write is what a retry must see.
func TestInterceptorReplicatedInsertOverwritesSameKey(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})

	appendCount := 0
	appendAt := func(timetick uint64, id int64) func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			appendCount++
			utility.ReplaceAppendResultTimeTick(ctx, timetick)
			utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(id-1))
			return newTestMessageID(id), nil
		}
	}
	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err := interceptor.DoAppend(ctx, withTestReplicateHeader(newIdempotentInsertMessage(t, "v1", "key-1")), appendAt(100, 10))
	require.NoError(t, err)
	ctx = utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err = interceptor.DoAppend(ctx, withTestReplicateHeader(newIdempotentInsertMessage(t, "v1", "key-1")), appendAt(200, 20))
	require.NoError(t, err)
	require.Equal(t, 2, appendCount)

	ctx = utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	msgID, err := interceptor.DoAppend(ctx, newIdempotentInsertMessage(t, "v1", "key-1"), appendAt(300, 30))
	require.NoError(t, err)
	require.Equal(t, 2, appendCount)
	require.True(t, newTestMessageID(20).EQ(msgID))
	require.Equal(t, uint64(200), utility.GetExtraAppendResult(ctx).TimeTick)
}

func TestInterceptorSecondaryNativeDuplicateReachesReplicateGate(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})

	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	appendCount := 0
	firstID := newTestMessageID(10)
	_, err := interceptor.DoAppend(ctx, newIdempotentInsertMessage(t, "v1", "key-1"), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return firstID, nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, appendCount)

	// After demotion, a native client retry can hit a key still present in the
	// recovered local idempotency window. It must still reach the inner replicate
	// interceptor, which rejects native writes in secondary role; returning the
	// previous duplicate result here would acknowledge an append that never
	// reaches the WAL.
	interceptor.replicateRole = func() replicateutil.Role { return replicateutil.RoleSecondary }
	ctx = utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err = interceptor.DoAppend(ctx, newIdempotentInsertMessage(t, "v1", "key-1"), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		return nil, status.NewReplicateViolation("non-replicate message cannot be received in secondary role")
	})
	require.Error(t, err)
	sErr := status.AsStreamingError(err)
	require.NotNil(t, sErr)
	require.True(t, sErr.IsReplicateViolation())
	require.Equal(t, 2, appendCount)
}

func TestInterceptorBypassesReplicatedTxnCommit(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	txnCtx := message.TxnContext{TxnID: 1, Keepalive: 10}

	newCommit := func() message.MutableMessage {
		return message.NewCommitTxnMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(&message.CommitTxnMessageHeader{}).
			WithBody(&message.CommitTxnMessageBody{}).
			WithIdempotencyKey("txn-key").
			MustBuildMutable().
			WithTxnContext(txnCtx)
	}

	appendCount := 0
	append := func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(int64(10 + appendCount)), nil
	}

	// A buffered body so the native commit carries an insert result.
	body := newIdempotentInsertMessageWithInsertResult(t, "v1", "", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{100}}},
		},
	}).WithTxnContext(txnCtx)
	_, err := interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), body, append)
	require.NoError(t, err)
	require.Equal(t, 1, appendCount)

	// Native commit seeds the window with txn-key ...
	_, err = interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), newCommit(), append)
	require.NoError(t, err)
	require.Equal(t, 2, appendCount)

	// ... and a duplicate native commit short-circuits (sanity check).
	_, err = interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), newCommit(), append)
	require.NoError(t, err)
	require.Equal(t, 2, appendCount)

	// A replicated commit with the same key must bypass the window and append.
	_, err = interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), withTestReplicateHeader(newCommit()), append)
	require.NoError(t, err)
	require.Equal(t, 3, appendCount)
}

func newReplicatedTxnBody(t *testing.T, txnCtx message.TxnContext, id int64, offset uint32) message.MutableMessage {
	t.Helper()
	return withTestReplicateHeader(newIdempotentInsertMessageWithInsertResult(t, "v1", "", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{offset},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{id}}},
		},
	}).WithTxnContext(txnCtx))
}

func newKeyedCommit(txnCtx message.TxnContext, bodyCnt uint64) message.MutableMessage {
	return message.NewCommitTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{BodyCnt: bodyCnt}).
		WithBody(&message.CommitTxnMessageBody{}).
		WithIdempotencyKey("txn-key").
		MustBuildMutable().
		WithTxnContext(txnCtx)
}

func TestTopologyChangeReclaimsReplicatedTxnBuffers(t *testing.T) {
	impl := newInterceptor(WindowConfig{})
	defer impl.Close()
	txn := message.TxnContext{TxnID: 8, Keepalive: 10}
	body := newReplicatedTxnBody(t, txn, 100, 0)
	commit := newKeyedCommit(txn, 1)
	build := func() *messagespb.IdempotentInsertResult {
		t.Helper()
		result, err := impl.txnInsertResultBuffers.BuildIfComplete(t.Context(), commit, 1)
		require.NoError(t, err)
		return result
	}
	ok := func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return newTestMessageID(1), nil
	}
	_, err := impl.DoAppend(newAppendTestContext(body), body, ok)
	require.NoError(t, err)
	alter := func(ignore bool) message.MutableMessage {
		return message.NewAlterReplicateConfigMessageBuilderV2().WithAllVChannel().
			WithHeader(&message.AlterReplicateConfigMessageHeader{Ignore: ignore}).
			WithBody(&message.AlterReplicateConfigMessageBody{}).MustBuildMutable()
	}
	_, err = impl.DoAppend(t.Context(), alter(true), ok)
	require.NoError(t, err)
	require.NotNil(t, build())
	_, err = impl.DoAppend(t.Context(), alter(false), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return nil, context.Canceled
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, impl.topologyGeneration)
	require.NotNil(t, build())
	_, err = impl.DoAppend(t.Context(), alter(false), ok)
	require.NoError(t, err)
	require.Nil(t, build())
	require.EqualValues(t, 1, impl.topologyGeneration)
}

// The replicate interceptor rejects a replicated commit whose accepted bodies
// fall short of its body count, and the source replays the whole transaction.
// Bodies that already landed are ignored on the replay, so their buffered
// results must survive the rejected commit: the commit that finally lands
// records every body.
func TestInterceptorReplicatedTxnReplayAfterRejectedCommitRecordsAllBodies(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	txnCtx := message.TxnContext{TxnID: 8, Keepalive: 10}
	appendCount := 0
	ok := func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(int64(10 + appendCount)), nil
	}
	fail := func(err error) func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			return nil, err
		}
	}
	newCtx := func() context.Context {
		return utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	}

	// First delivery: body 1 lands, body 2 fails, the commit is rejected.
	_, err := interceptor.DoAppend(newCtx(), newReplicatedTxnBody(t, txnCtx, 700, 0), ok)
	require.NoError(t, err)
	_, err = interceptor.DoAppend(newCtx(), newReplicatedTxnBody(t, txnCtx, 701, 1), fail(status.NewInner("append failed")))
	require.Error(t, err)
	_, err = interceptor.DoAppend(newCtx(), withTestReplicateHeader(newKeyedCommit(txnCtx, 2)), fail(status.NewTransactionExpired("body count mismatch")))
	require.Error(t, err)

	// Replay: body 1 is ignored as already accepted, body 2 and the commit land.
	_, err = interceptor.DoAppend(newCtx(), newReplicatedTxnBody(t, txnCtx, 700, 0), fail(status.NewIgnoreOperation("already accepted")))
	require.Error(t, err)
	_, err = interceptor.DoAppend(newCtx(), newReplicatedTxnBody(t, txnCtx, 701, 1), ok)
	require.NoError(t, err)
	_, err = interceptor.DoAppend(newCtx(), withTestReplicateHeader(newKeyedCommit(txnCtx, 2)), ok)
	require.NoError(t, err)
	require.Equal(t, 3, appendCount)

	ctx := newCtx()
	_, err = interceptor.DoAppend(ctx, newKeyedCommit(message.TxnContext{TxnID: 9, Keepalive: 10}, 2), ok)
	require.NoError(t, err)
	require.Equal(t, 3, appendCount, "the retry must be served from the window")
	extra := utility.GetExtraAppendResult(ctx).Extra.(*messagespb.IdempotentInsertResult)
	require.ElementsMatch(t, []int64{700, 701}, extra.GetIds().GetIntId().GetData())
}

// The replicate interceptor accepts a body before the body's insert result is
// buffered here. After a stream reconnect, a replayed commit can run while the
// original body is still between the two steps. The commit must wait for the
// body's result, or it lands without its key recorded.
func TestInterceptorReplicatedCommitWaitsForInflightBodyResult(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	txnCtx := message.TxnContext{TxnID: 12, Keepalive: 10}
	var appendCount atomic.Int32
	ok := func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		n := appendCount.Add(1)
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(int64(10 + n)), nil
	}
	newCtx := func() context.Context {
		return utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	}

	_, err := interceptor.DoAppend(newCtx(), newReplicatedTxnBody(t, txnCtx, 700, 0), ok)
	require.NoError(t, err)

	// The original body 2 is accepted by the inner layers, but its append does
	// not return yet.
	bodyAccepted := make(chan struct{})
	releaseBody := make(chan struct{})
	bodyDone := make(chan error, 1)
	go func() {
		_, err := interceptor.DoAppend(newCtx(), newReplicatedTxnBody(t, txnCtx, 701, 1), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			close(bodyAccepted)
			<-releaseBody
			return ok(ctx, msg)
		})
		bodyDone <- err
	}()
	<-bodyAccepted

	// The replayed commit arrives on the reconnected stream.
	var commitAppended atomic.Bool
	commitDone := make(chan error, 1)
	go func() {
		_, err := interceptor.DoAppend(newCtx(), withTestReplicateHeader(newKeyedCommit(txnCtx, 2)), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			commitAppended.Store(true)
			return ok(ctx, msg)
		})
		commitDone <- err
	}()
	require.Never(t, commitAppended.Load, 200*time.Millisecond, 10*time.Millisecond,
		"the commit must wait until the in-flight body has buffered its result")

	close(releaseBody)
	require.NoError(t, <-bodyDone)
	require.NoError(t, <-commitDone)
	require.EqualValues(t, 3, appendCount.Load())

	ctx := newCtx()
	_, err = interceptor.DoAppend(ctx, newKeyedCommit(message.TxnContext{TxnID: 13, Keepalive: 10}, 2), ok)
	require.NoError(t, err)
	require.EqualValues(t, 3, appendCount.Load(), "the retry must be served from the window")
	extra := utility.GetExtraAppendResult(ctx).Extra.(*messagespb.IdempotentInsertResult)
	require.ElementsMatch(t, []int64{700, 701}, extra.GetIds().GetIntId().GetData())
}

// appendInBackground runs DoAppend in another goroutine. Its append blocks
// until release is closed, after it has signaled entered.
func appendInBackground(interceptor *idempotencyInterceptor, msg message.MutableMessage, inner interceptors.Append) (chan struct{}, chan struct{}, chan error) {
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
		_, err := interceptor.DoAppend(ctx, msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			close(entered)
			<-release
			return inner(ctx, msg)
		})
		done <- err
	}()
	return entered, release, done
}

// The replicate interceptor advances the replicate checkpoint before a
// replicated keyed write returns here to be recorded. A promotion in that gap
// would let a client retry the key before the window holds it, so an
// AlterReplicateConfig waits until the replicated write is recorded.
func TestInterceptorAlterReplicateConfigWaitsForReplicatedRecord(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	var appendCount atomic.Int32
	ok := func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		n := appendCount.Add(1)
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(int64(10 + n)), nil
	}

	entered, release, insertDone := appendInBackground(interceptor, withTestReplicateHeader(newIdempotentInsertMessageWithInsertResult(t, "v1", "key-p", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{800}}}},
	})), ok)
	<-entered

	var alterAppended atomic.Bool
	alterDone := make(chan error, 1)
	go func() {
		alter := message.NewAlterReplicateConfigMessageBuilderV2().WithAllVChannel().
			WithHeader(&message.AlterReplicateConfigMessageHeader{}).
			WithBody(&message.AlterReplicateConfigMessageBody{}).MustBuildMutable()
		_, err := interceptor.DoAppend(context.Background(), alter, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			alterAppended.Store(true)
			return newTestMessageID(30), nil
		})
		alterDone <- err
	}()
	require.Never(t, alterAppended.Load, 200*time.Millisecond, 10*time.Millisecond,
		"the promotion must wait until the replicated write is recorded")

	close(release)
	require.NoError(t, <-insertDone)
	require.NoError(t, <-alterDone)

	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err := interceptor.DoAppend(ctx, newIdempotentInsertMessage(t, "v1", "key-p"), ok)
	require.NoError(t, err)
	require.EqualValues(t, 1, appendCount.Load(), "the retry must be served from the window")
	extra := utility.GetExtraAppendResult(ctx).Extra.(*messagespb.IdempotentInsertResult)
	require.Equal(t, []int64{800}, extra.GetIds().GetIntId().GetData())
}

func TestInterceptorNativeRetryDuringPromotion(t *testing.T) {
	impl := newInterceptor(WindowConfig{})
	defer impl.Close()
	role := replicateutil.RoleSecondary
	impl.replicateRole = func() replicateutil.Role { return role }
	insert := newIdempotentInsertMessage(t, "v1", "key")
	replicated := withTestReplicateHeader(newIdempotentInsertMessage(t, "v1", "key"))
	firstID, err := impl.DoAppend(newAppendTestContext(replicated), replicated, func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(10), nil
	})
	require.NoError(t, err)

	alter := message.NewAlterReplicateConfigMessageBuilderV2().WithAllVChannel().
		WithHeader(&message.AlterReplicateConfigMessageHeader{}).
		WithBody(&message.AlterReplicateConfigMessageBody{}).MustBuildMutable()
	entered, release, promoted := appendInBackground(impl, alter, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		role = replicateutil.RolePrimary
		return newTestMessageID(11), nil
	})
	<-entered
	started := make(chan struct{})
	done := make(chan appendResult, 1)
	go func() {
		close(started)
		id, err := impl.DoAppend(newAppendTestContext(insert), insert, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			return newTestMessageID(12), nil
		})
		done <- appendResult{id: id, err: err}
	}()
	<-started
	select {
	case <-done:
		close(release)
		<-promoted
		t.Fatal("retry completed before promotion")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-promoted)
	retry := <-done
	require.NoError(t, retry.err)
	require.True(t, firstID.EQ(retry.id))
}

func TestResumedOwnerRechecksWindowAfterTwoRoleChanges(t *testing.T) {
	impl := newInterceptor(WindowConfig{})
	defer impl.Close()
	entered, resume := make(chan struct{}), make(chan struct{})
	result := make(chan appendResult, 1)
	msg := newIdempotentInsertMessage(t, "v1", "key")
	go func() {
		id, err := impl.DoAppend(newAppendTestContext(msg), msg, func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			err := interceptors.WaitOutsideAppend(ctx, func() error {
				close(entered)
				<-resume
				return nil
			})
			return newTestMessageID(2), err
		})
		result <- appendResult{id: id, err: err}
	}()
	<-entered
	switchRole := func(role replicateutil.Role) {
		alter := message.NewAlterReplicateConfigMessageBuilderV2().WithAllVChannel().
			WithHeader(&message.AlterReplicateConfigMessageHeader{}).
			WithBody(&message.AlterReplicateConfigMessageBody{}).MustBuildMutable()
		_, err := impl.DoAppend(t.Context(), alter, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			impl.replicateRole = func() replicateutil.Role { return role }
			return newTestMessageID(3), nil
		})
		require.NoError(t, err)
	}
	switchRole(replicateutil.RoleSecondary)
	replicated := withTestReplicateHeader(newIdempotentInsertMessage(t, "v1", "key"))
	first, err := impl.DoAppend(newAppendTestContext(replicated), replicated, func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(10), nil
	})
	require.NoError(t, err)
	switchRole(replicateutil.RolePrimary)
	close(resume)
	got := <-result
	require.NoError(t, got.err)
	require.True(t, first.EQ(got.id))
}

func TestInterceptorDemotionWaitsForNativeOwner(t *testing.T) {
	impl := newInterceptor(WindowConfig{})
	defer impl.Close()
	insert := newIdempotentInsertMessage(t, "v1", "key")
	entered, release, ownerDone := appendInBackground(impl, insert, func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(10), nil
	})
	<-entered
	alter := message.NewAlterReplicateConfigMessageBuilderV2().WithAllVChannel().
		WithHeader(&message.AlterReplicateConfigMessageHeader{}).
		WithBody(&message.AlterReplicateConfigMessageBody{}).MustBuildMutable()
	recorded := make(chan bool, 1)
	go func() {
		_, _ = impl.DoAppend(context.Background(), alter, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			w := impl.cache.acquireWindow("v1")
			recorded <- w.Len() == 1 && w.InflightLen() == 0
			w.release()
			return newTestMessageID(11), nil
		})
	}()
	select {
	case <-recorded:
		close(release)
		<-ownerDone
		t.Fatal("demotion ran before the native owner recorded its result")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-ownerDone)
	require.True(t, <-recorded)
}

// A replicated begin drops the buffer of its txn after its append. A body of
// the same txn that a reconnected stream replays in that gap must not lose its
// buffered result to that drop.
func TestInterceptorReplicatedBeginDoesNotDropLaterBodyResult(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	txnCtx := message.TxnContext{TxnID: 14, Keepalive: 10}
	var appendCount atomic.Int32
	ok := func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		n := appendCount.Add(1)
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(int64(10 + n)), nil
	}
	newCtx := func() context.Context {
		return utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	}

	begin := withTestReplicateHeader(message.NewBeginTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().
		WithTxnContext(txnCtx))
	entered, release, beginDone := appendInBackground(interceptor, begin, ok)
	<-entered

	var bodyAppended atomic.Bool
	bodyDone := make(chan error, 1)
	go func() {
		_, err := interceptor.DoAppend(newCtx(), newReplicatedTxnBody(t, txnCtx, 900, 0), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			bodyAppended.Store(true)
			return ok(ctx, msg)
		})
		bodyDone <- err
	}()
	require.Never(t, bodyAppended.Load, 200*time.Millisecond, 10*time.Millisecond,
		"the body must wait until the begin has dropped the old buffer")

	close(release)
	require.NoError(t, <-beginDone)
	require.NoError(t, <-bodyDone)
	_, err := interceptor.DoAppend(newCtx(), withTestReplicateHeader(newKeyedCommit(txnCtx, 1)), ok)
	require.NoError(t, err)
	require.EqualValues(t, 3, appendCount.Load())

	ctx := newCtx()
	_, err = interceptor.DoAppend(ctx, newKeyedCommit(message.TxnContext{TxnID: 15, Keepalive: 10}, 1), ok)
	require.NoError(t, err)
	require.EqualValues(t, 3, appendCount.Load(), "the retry must be served from the window")
	extra := utility.GetExtraAppendResult(ctx).Extra.(*messagespb.IdempotentInsertResult)
	require.Equal(t, []int64{900}, extra.GetIds().GetIntId().GetData())
}

// After a restart the replicate side still holds the bodies persisted before
// it, but the idempotency buffer is empty, so only the bodies delivered after
// the restart are buffered. A commit whose buffered body count falls short of
// its body count must not be recorded: a missing record lets a retry append
// again, while a partial record would answer it with missing primary keys.
func TestInterceptorReplicatedTxnCommitWithMissingBodiesIsNotRecorded(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	txnCtx := message.TxnContext{TxnID: 10, Keepalive: 10}
	appendCount := 0
	ok := func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(int64(10 + appendCount)), nil
	}
	newCtx := func() context.Context {
		return utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	}

	// Body 1 landed before the restart and is ignored on the resend.
	_, err := interceptor.DoAppend(newCtx(), newReplicatedTxnBody(t, txnCtx, 700, 0), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return nil, status.NewIgnoreOperation("already accepted")
	})
	require.Error(t, err)
	_, err = interceptor.DoAppend(newCtx(), newReplicatedTxnBody(t, txnCtx, 701, 1), ok)
	require.NoError(t, err)
	_, err = interceptor.DoAppend(newCtx(), withTestReplicateHeader(newKeyedCommit(txnCtx, 2)), ok)
	require.NoError(t, err)
	require.Equal(t, 2, appendCount)

	// A native retry of the key is the owner and appends.
	_, err = interceptor.DoAppend(newCtx(), newKeyedCommit(message.TxnContext{TxnID: 11, Keepalive: 10}, 0), ok)
	require.Error(t, err, "the native commit has no buffered bodies, so it fails as an owner instead of being served")
	require.Equal(t, 2, appendCount)
	require.Equal(t, 0, testWindow(t, interceptor, "v1").Len())
}

// seedReplicatedKey records key on the window through a replicated insert, the
// way an earlier write that the source has since evicted would have.
func seedReplicatedKey(t *testing.T, interceptor *idempotencyInterceptor, key string, id int64) {
	t.Helper()
	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err := interceptor.DoAppend(ctx, withTestReplicateHeader(newIdempotentInsertMessageWithInsertResult(t, "v1", key, &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{id}}}},
	})), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		require.Equal(t, message.IdempotencyKey(key), message.IdempotencyKeyOf(msg), "a recorded write keeps its key in the WAL")
		utility.ReplaceAppendResultTimeTick(ctx, 50)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(4))
		return newTestMessageID(5), nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, testWindow(t, interceptor, "v1").Len())
}

// A replicated write that lands under a key but cannot be recorded makes any
// entry held for that key describe an older write. The entry must be dropped,
// or a retry after a promotion is answered with the older write's primary keys.
func TestInterceptorUnrecordableReplicatedTxnForgetsStaleEntry(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	seedReplicatedKey(t, interceptor, "txn-key", 1)

	txnCtx := message.TxnContext{TxnID: 12, Keepalive: 10}
	ok := func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(20), nil
	}
	newCtx := func() context.Context {
		return utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	}
	// Body 1 is ignored as already accepted, so the commit cannot be recorded.
	_, err := interceptor.DoAppend(newCtx(), newReplicatedTxnBody(t, txnCtx, 700, 0), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return nil, status.NewIgnoreOperation("already accepted")
	})
	require.Error(t, err)
	_, err = interceptor.DoAppend(newCtx(), newReplicatedTxnBody(t, txnCtx, 701, 1), ok)
	require.NoError(t, err)
	_, err = interceptor.DoAppend(newCtx(), withTestReplicateHeader(newKeyedCommit(txnCtx, 2)), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		require.Empty(t, message.IdempotencyKeyOf(msg), "the WAL summary must not restore a key the window forgot")
		return ok(ctx, msg)
	})
	require.NoError(t, err)

	require.Equal(t, BeginDecisionOwner, testWindow(t, interceptor, "v1").Begin("txn-key", nil).Decision)
}

// The same holds for a replicated insert whose result header cannot be read.
func TestInterceptorMalformedReplicatedInsertForgetsStaleEntry(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	seedReplicatedKey(t, interceptor, "key-1", 1)

	malformed := withTestReplicateHeader(newIdempotentInsertMessageWithInsertResult(t, "v1", "key-1", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0, 1},
		Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10}}}},
	}))
	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err := interceptor.DoAppend(ctx, malformed, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		require.Empty(t, message.IdempotencyKeyOf(msg), "the WAL summary must not restore a key the window forgot")
		return newTestMessageID(30), nil
	})
	require.NoError(t, err, "a replicated write must land even when its key cannot be recorded")

	require.Equal(t, BeginDecisionOwner, testWindow(t, interceptor, "v1").Begin("key-1", nil).Decision)
}

// After a restart the replicate side recovers an open replicated transaction
// from the WAL and ignores the resent bodies it already holds. Restoring their
// buffered results from the same TxnBuffer lets the commit record every body.
//
// A replicated body keeps the source cluster's finite keepalive (only the begin
// is rewritten to infinite), and the reopened WAL places the vchannel MVCC far
// ahead of the body's timetick. The restored result must survive that: the
// source owns the transaction's lifecycle, so reclamation relies on the
// txn-active check alone.
func TestInterceptorRestoresReplicatedTxnBuffersFromTxnBuffer(t *testing.T) {
	for _, format := range []string{"insert_v1", "insert_v2", "upsert"} {
		t.Run(format, func(t *testing.T) {
			makeBody := func(txnCtx message.TxnContext, pk int64, offset uint32) message.MutableMessage {
				if format == "insert_v1" {
					return newReplicatedTxnBody(t, txnCtx, pk, offset)
				}
				rows := &message.InsertRows{
					PrimaryKeys:       &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{pk}}}},
					RowIdsEncoding:    &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: []int64{pk}}},
					RequestRowMapping: &messagespb.RequestRowMapping{RowOffsets: []uint32{offset}},
				}
				partitions := []*message.PartitionSegmentAssignment{{PartitionId: 1, Rows: 1}}
				var body message.MutableMessage
				if format == "insert_v2" {
					body = message.NewInsertMessageBuilderV2().WithVChannel("v1").WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1, Partitions: partitions}).WithBody(&message.InsertMessageBody{Rows: rows}).MustBuildMutable()
				} else {
					body = message.NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(&message.UpsertMessageHeader{CollectionId: 1, Partitions: partitions}).WithBody(&message.UpsertMessageBody{Rows: rows}).MustBuildMutable()
				}
				return withTestReplicateHeader(body.WithTxnContext(txnCtx))
			}
			beginCtx := message.TxnContext{TxnID: 13, Keepalive: message.TxnKeepaliveInfinite}
			bodyCtx := message.TxnContext{TxnID: 13, Keepalive: 10 * time.Second}
			rh := &message.ReplicateHeader{
				ClusterID:              "source-cluster",
				MessageID:              newTestMessageID(1),
				LastConfirmedMessageID: newTestMessageID(1),
				TimeTick:               1,
				VChannel:               "v1",
			}
			begin := message.NewBeginTxnMessageBuilderV2().
				WithVChannel("v1").
				WithHeader(&message.BeginTxnMessageHeader{}).
				WithBody(&message.BeginTxnMessageBody{}).
				MustBuildMutable().
				WithTxnContext(beginCtx).
				WithReplicateHeader(rh).
				WithTimeTick(10).
				WithLastConfirmed(newTestMessageID(9)).
				IntoImmutableMessage(newTestMessageID(10))
			body1 := makeBody(bodyCtx, 700, 0).
				WithTimeTick(11).
				WithLastConfirmed(newTestMessageID(9)).
				IntoImmutableMessage(newTestMessageID(11))
			txnBuffer := utility.NewTxnBuffer(mlog.With(), metricsutil.NewScanMetrics(types.PChannelInfo{}).NewScannerMetrics())
			txnBuffer.HandleImmutableMessages([]message.ImmutableMessage{begin, body1}, 11)

			// The reopened WAL's recovery MVCC is far beyond the body's timetick plus one
			// source keepalive: without the replicated-body exemption this Restore would
			// expire the builder it just filled.
			recoveryTimeTick := tsoutil.AddPhysicalDurationOnTs(11, 2*bodyCtx.Keepalive)
			mvccManager := mvcc.NewMVCCManager(recoveryTimeTick)
			mvccManager.ApplyRecoveryBarrier("v1", recoveryTimeTick)
			paramtable.Init()
			for _, name := range []string{"legacy", "ordered"} {
				t.Run(name, func(t *testing.T) {
					snapshot := &recovery.RecoverySnapshot{TxnBuffer: txnBuffer}
					if name == "ordered" {
						snapshot.SummaryRecovery = &idempotencyview.RecoverySnapshot{}
					}
					interceptor := NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{
						Context: t.Context(), MVCCManager: mvccManager, InitialRecoverSnapshot: snapshot,
					}).(*idempotencyInterceptor)
					defer interceptor.Close()
					ok := func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
						utility.ReplaceAppendResultTimeTick(ctx, 100)
						utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
						return newTestMessageID(20), nil
					}
					newCtx := func() context.Context {
						return utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
					}
					_, err := interceptor.DoAppend(newCtx(), makeBody(bodyCtx, 700, 0), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
						return nil, status.NewIgnoreOperation("already accepted")
					})
					require.Error(t, err)
					_, err = interceptor.DoAppend(newCtx(), makeBody(bodyCtx, 701, 1), ok)
					require.NoError(t, err)
					_, err = interceptor.DoAppend(newCtx(), withTestReplicateHeader(newKeyedCommit(bodyCtx, 2)), ok)
					require.NoError(t, err)

					entry := testWindow(t, interceptor, "v1").Begin("txn-key", nil)
					require.Equal(t, BeginDecisionDuplicate, entry.Decision)
					require.ElementsMatch(t, []int64{700, 701}, entry.Entry.InsertResult.GetIds().GetIntId().GetData())
				})
			}
		})
	}
}

// A replicated transaction is recorded on its commit with the insert results
// merged from its replicated bodies, so a native commit retrying the same key
// after a promotion short-circuits with the source cluster's primary keys.
func TestInterceptorRecordsReplicatedTxnCommit(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	txnCtx := message.TxnContext{TxnID: 7, Keepalive: 10}
	newCommit := func() message.MutableMessage { return newKeyedCommit(txnCtx, 1) }
	appendCount := 0
	append := func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(int64(10 + appendCount)), nil
	}

	body := withTestReplicateHeader(newIdempotentInsertMessageWithInsertResult(t, "v1", "", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{700}}},
		},
	}).WithTxnContext(txnCtx))
	_, err := interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), body, append)
	require.NoError(t, err)
	_, err = interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), withTestReplicateHeader(newCommit()), append)
	require.NoError(t, err)
	require.Equal(t, 2, appendCount)

	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	msgID, err := interceptor.DoAppend(ctx, newCommit(), append)
	require.NoError(t, err)
	require.Equal(t, 2, appendCount)
	require.True(t, newTestMessageID(12).EQ(msgID))
	extra := utility.GetExtraAppendResult(ctx).Extra.(*messagespb.IdempotentInsertResult)
	require.Equal(t, []int64{700}, extra.GetIds().GetIntId().GetData())
}

func TestInterceptorDuplicateTxnCommitRollsBackRetriedTxn(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	ownerTxn := message.TxnContext{TxnID: 1, Keepalive: 10}
	retryTxn := message.TxnContext{TxnID: 2, Keepalive: 10}

	newCommit := func(txnCtx message.TxnContext) message.MutableMessage {
		return message.NewCommitTxnMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(&message.CommitTxnMessageHeader{}).
			WithBody(&message.CommitTxnMessageBody{}).
			WithIdempotencyKey("txn-key").
			MustBuildMutable().
			WithTxnContext(txnCtx)
	}
	newBody := func(txnCtx message.TxnContext, id int64) message.MutableMessage {
		return newIdempotentInsertMessageWithInsertResult(t, "v1", "", &messagespb.IdempotentInsertResult{
			RowOffsets: []uint32{0},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{id}}},
			},
		}).WithTxnContext(txnCtx)
	}

	var appended []message.MutableMessage
	appendWithTT := func(tt uint64) func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			appended = append(appended, msg)
			utility.ReplaceAppendResultTimeTick(ctx, tt)
			utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
			return newTestMessageID(int64(10 + len(appended))), nil
		}
	}

	// Owner txn commits the key.
	_, err := interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), newBody(ownerTxn, 100), appendWithTT(100))
	require.NoError(t, err)
	ownerID, err := interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), newCommit(ownerTxn), appendWithTT(100))
	require.NoError(t, err)
	require.Len(t, appended, 2)

	// Client retry: a fresh txnID re-appends the body, then its commit hits the
	// duplicate path. The interceptor must roll back the retried txn through the
	// inner chain, reclaim its body buffer, and return the owner's result. Model
	// the txn manager: the owner's txn was closed by its commit, the retried txn
	// session is still open.
	interceptor.txnActive = func(txnID message.TxnID) bool { return txnID == retryTxn.TxnID }
	_, err = interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), newBody(retryTxn, 100), appendWithTT(999))
	require.NoError(t, err)
	require.Len(t, appended, 3)

	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	retryCommit := newCommit(retryTxn)
	msgID, err := interceptor.DoAppend(ctx, retryCommit, appendWithTT(999))
	require.NoError(t, err)
	require.True(t, ownerID.EQ(msgID))

	require.Len(t, appended, 4)
	rollback := appended[3]
	require.Equal(t, message.MessageTypeRollbackTxn, rollback.MessageType())
	require.Equal(t, message.TxnID(2), rollback.TxnContext().TxnID)
	require.Equal(t, "v1", rollback.VChannel())

	// The duplicate response carries the owner's commit facts, not the rollback's.
	extra := utility.GetExtraAppendResult(ctx)
	require.Equal(t, uint64(100), extra.TimeTick)
	require.Nil(t, extra.TxnCtx)

	// The retried txn's insert-result buffer is reclaimed immediately.
	require.Nil(t, interceptor.txnInsertResultBuffers.Build(retryCommit))

	// When the txn session is already resolved (e.g. a concurrent duplicate that
	// shares the owner's txnID), no rollback is synthesized.
	interceptor.txnActive = func(message.TxnID) bool { return false }
	_, err = interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), newCommit(message.TxnContext{TxnID: 3, Keepalive: 10}), appendWithTT(999))
	require.NoError(t, err)
	require.Len(t, appended, 4)
}

// When the owner's commit append fails, a waiter with its own retried txnID
// must still reclaim its txn insert-result buffer, but must NOT synthesize a
// rollback: a same-txnID concurrent commit may be legitimately retried by the
// client after the owner's failure.
func TestInterceptorWaitErrorReclaimsRetriedTxnBuffer(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	ownerTxn := message.TxnContext{TxnID: 1, Keepalive: 10}
	retryTxn := message.TxnContext{TxnID: 2, Keepalive: 10}
	appendErr := errors.New("owner append failed")

	newCommit := func(txnCtx message.TxnContext) message.MutableMessage {
		return message.NewCommitTxnMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(&message.CommitTxnMessageHeader{}).
			WithBody(&message.CommitTxnMessageBody{}).
			WithIdempotencyKey("txn-key").
			MustBuildMutable().
			WithTxnContext(txnCtx)
	}

	// Buffer a body under the retried txnID.
	body := newIdempotentInsertMessageWithInsertResult(t, "v1", "", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{100}}},
		},
	}).WithTxnContext(retryTxn)
	_, err := interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), body, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return newTestMessageID(10), nil
	})
	require.NoError(t, err)

	// And one under the owner's txnID so its commit passes the nil-result guard.
	ownerBody := newIdempotentInsertMessageWithInsertResult(t, "v1", "", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{200}}},
		},
	}).WithTxnContext(ownerTxn)
	_, err = interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), ownerBody, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return newTestMessageID(12), nil
	})
	require.NoError(t, err)

	ownerStarted := make(chan struct{})
	releaseOwner := make(chan struct{})
	ownerDone := make(chan appendResult, 1)
	waiterDone := make(chan appendResult, 1)

	go func() {
		ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
		msgID, err := interceptor.DoAppend(ctx, newCommit(ownerTxn), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			close(ownerStarted)
			<-releaseOwner
			return nil, appendErr
		})
		ownerDone <- appendResult{id: msgID, err: err}
	}()

	select {
	case <-ownerStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("owner append did not start")
	}

	waiterAppends := atomic.Int32{}
	go func() {
		ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
		msgID, err := interceptor.DoAppend(ctx, newCommit(retryTxn), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			waiterAppends.Add(1)
			return newTestMessageID(11), nil
		})
		waiterDone <- appendResult{id: msgID, err: err}
	}()

	select {
	case result := <-waiterDone:
		t.Fatalf("waiter returned before owner completed: %+v", result)
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseOwner)
	require.ErrorIs(t, (<-ownerDone).err, appendErr)
	require.ErrorIs(t, (<-waiterDone).err, appendErr)
	// No rollback (or any append) was synthesized on the waiter's error path.
	require.Zero(t, waiterAppends.Load())
	// The retried txn's buffer is reclaimed immediately instead of lazily.
	require.Nil(t, interceptor.txnInsertResultBuffers.Build(newCommit(retryTxn)))
}

// A waiter whose OWN context is canceled must not reclaim the (vchannel,
// txnID) buffer: the owner may still sit between Begin and Build, and deleting
// the buffer would permanently commit a window entry without its insert result
// (later duplicates would silently return the retry's own unpersisted IDs).
func TestInterceptorWaitCtxCancelKeepsTxnBuffer(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	ownerTxn := message.TxnContext{TxnID: 1, Keepalive: 10}
	retryTxn := message.TxnContext{TxnID: 2, Keepalive: 10}

	newCommit := func(txnCtx message.TxnContext) message.MutableMessage {
		return message.NewCommitTxnMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(&message.CommitTxnMessageHeader{}).
			WithBody(&message.CommitTxnMessageBody{}).
			WithIdempotencyKey("txn-key").
			MustBuildMutable().
			WithTxnContext(txnCtx)
	}

	// Buffer a body under the retried txnID.
	body := newIdempotentInsertMessageWithInsertResult(t, "v1", "", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{100}}},
		},
	}).WithTxnContext(retryTxn)
	_, err := interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), body, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return newTestMessageID(10), nil
	})
	require.NoError(t, err)

	// And one under the owner's txnID so its commit passes the nil-result guard.
	ownerBody := newIdempotentInsertMessageWithInsertResult(t, "v1", "", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{200}}},
		},
	}).WithTxnContext(ownerTxn)
	_, err = interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), ownerBody, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return newTestMessageID(13), nil
	})
	require.NoError(t, err)

	ownerStarted := make(chan struct{})
	releaseOwner := make(chan struct{})
	ownerDone := make(chan appendResult, 1)
	go func() {
		ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
		msgID, err := interceptor.DoAppend(ctx, newCommit(ownerTxn), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			close(ownerStarted)
			<-releaseOwner
			utility.ReplaceAppendResultTimeTick(ctx, 100)
			utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
			return newTestMessageID(11), nil
		})
		ownerDone <- appendResult{id: msgID, err: err}
	}()

	select {
	case <-ownerStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("owner append did not start")
	}

	// The waiter's context is already canceled, so Wait exits without the
	// owner having resolved — the buffer must survive.
	canceledCtx, cancel := context.WithCancel(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}))
	cancel()
	_, err = interceptor.DoAppend(canceledCtx, newCommit(retryTxn), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		t.Error("canceled waiter must not append")
		return nil, nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.NotNil(t, interceptor.txnInsertResultBuffers.Build(newCommit(retryTxn)))

	close(releaseOwner)
	require.NoError(t, (<-ownerDone).err)
}

// A keyed commit whose txn insert-result buffer expired (nil Build) must FAIL
// instead of Completing: a committed entry with a nil IdempotentResult would
// permanently answer later duplicates with the retry's own unpersisted IDs.
func TestInterceptorOwnerCommitFailsOnLostInsertResults(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	commit := message.NewCommitTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{}).
		WithBody(&message.CommitTxnMessageBody{}).
		WithIdempotencyKey("txn-key").
		MustBuildMutable().
		WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: 10})

	appendCount := 0
	_, err := interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), commit, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		return newTestMessageID(10), nil
	})
	require.Error(t, err)
	require.ErrorContains(t, err, "lost its buffered insert results")
	// Must classify as TransactionExpired: it is unrecoverable for the resumable
	// producer (a bare commit retry deterministically fails again) and triggers
	// produceTxn's whole-transaction rebuild, which repopulates the buffer.
	sErr := status.AsStreamingError(err)
	require.NotNil(t, sErr)
	require.True(t, sErr.IsTxnExpired())
	require.True(t, sErr.IsUnrecoverable())
	require.Zero(t, appendCount)
	// The key is released: a whole-txn retry (with rebuffered bodies) re-owns it.
	require.Equal(t, 0, testWindow(t, interceptor, "v1").Len())
	require.Equal(t, 0, testWindow(t, interceptor, "v1").InflightLen())
}

// A retry still names the original write after a DDL removes its data. It
// must return that write's result rather than insert the deleted rows again.
func TestInterceptorDDLPreservesIdempotentResult(t *testing.T) {
	ddls := map[string]func() message.MutableMessage{
		"drop-collection": func() message.MutableMessage {
			return message.NewDropCollectionMessageBuilderV1().WithVChannel("v1").
				WithHeader(&message.DropCollectionMessageHeader{CollectionId: 1}).
				WithBody(&msgpb.DropCollectionRequest{}).MustBuildMutable()
		},
		"truncate": func() message.MutableMessage {
			return message.NewTruncateCollectionMessageBuilderV2().WithVChannel("v1").
				WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 1}).
				WithBody(&message.TruncateCollectionMessageBody{}).MustBuildMutable()
		},
		"drop-partition": func() message.MutableMessage {
			return message.NewDropPartitionMessageBuilderV1().WithVChannel("v1").
				WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1, PartitionId: 10}).
				WithBody(&msgpb.DropPartitionRequest{}).MustBuildMutable()
		},
	}
	for name, buildDDL := range ddls {
		for _, replicated := range []bool{false, true} {
			t.Run(name+"/replicated="+strconv.FormatBool(replicated), func(t *testing.T) {
				interceptor := newInterceptor(WindowConfig{})
				defer interceptor.Close()
				result := &messagespb.IdempotentInsertResult{
					RowOffsets: []uint32{0},
					Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{42}}}},
				}
				newInsert := func(key string) message.MutableMessage {
					return newIdempotentInsertMessageWithInsertResult(t, "v1", key, result)
				}
				ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
				firstID, err := interceptor.DoAppend(ctx, newInsert("original-key"), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
					utility.ReplaceAppendResultTimeTick(ctx, 100)
					utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
					return newTestMessageID(10), nil
				})
				require.NoError(t, err)
				ddl := buildDDL()
				if replicated {
					ddl = withTestReplicateHeader(ddl)
				}
				ddlAppended := false
				_, err = interceptor.DoAppend(ctx, ddl, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
					ddlAppended = true
					return newTestMessageID(20), nil
				})
				require.NoError(t, err)
				require.True(t, ddlAppended)
				ctx = utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
				retryID, err := interceptor.DoAppend(ctx, newInsert("original-key"), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
					t.Fatal("delayed retry must not append the old insert again")
					return nil, nil
				})
				require.NoError(t, err)
				require.True(t, firstID.EQ(retryID))
				extra := utility.GetExtraAppendResult(ctx)
				require.Equal(t, uint64(100), extra.TimeTick)
				require.True(t, newTestMessageID(9).EQ(extra.LastConfirmedMessageID))
				require.True(t, proto.Equal(result, extra.Extra))
				// A new logical insert has a new key and can execute normally.
				freshAppended := false
				ctx = utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
				_, err = interceptor.DoAppend(ctx, newInsert("new-key"), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
					freshAppended = true
					utility.ReplaceAppendResultTimeTick(ctx, 300)
					utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(20))
					return newTestMessageID(30), nil
				})
				require.NoError(t, err)
				require.True(t, freshAppended)
			})
		}
	}
}

func TestInterceptorDuplicateReturnsInsertIDs(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	insertResult := &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{1, 0},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{101, 100}}},
		},
	}
	msg := newIdempotentInsertMessageWithInsertResult(t, "v1", "key-1", insertResult)

	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	firstID := newTestMessageID(10)
	_, err := interceptor.DoAppend(ctx, msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return firstID, nil
	})
	require.NoError(t, err)

	ctx = utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err = interceptor.DoAppend(ctx, msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return newTestMessageID(11), nil
	})
	require.NoError(t, err)

	// The duplicate path decodes the stored entry, so the extra is a distinct
	// instance with identical content, not the original header pointer.
	extra := utility.GetExtraAppendResult(ctx).Extra.(*messagespb.IdempotentInsertResult)
	require.True(t, proto.Equal(insertResult, extra))
	require.Equal(t, []uint32{1, 0}, extra.GetRowOffsets())
	require.Equal(t, []int64{101, 100}, extra.GetIds().GetIntId().GetData())
}

func TestInterceptorWaitsForInflightOwnerResult(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	ownerMsg := newIdempotentInsertMessage(t, "v1", "key-wait")
	waiterMsg := newIdempotentInsertMessage(t, "v1", "key-wait")

	ownerStarted := make(chan struct{})
	releaseOwner := make(chan struct{})
	ownerDone := make(chan appendResult, 1)
	waiterDone := make(chan appendResult, 1)
	appendCount := atomic.Int32{}

	go func() {
		ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
		msgID, err := interceptor.DoAppend(ctx, ownerMsg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			appendCount.Add(1)
			close(ownerStarted)
			<-releaseOwner
			utility.ReplaceAppendResultTimeTick(ctx, 100)
			utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
			return newTestMessageID(10), nil
		})
		ownerDone <- appendResult{id: msgID, err: err}
	}()

	select {
	case <-ownerStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("owner append did not start")
	}

	go func() {
		ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
		msgID, err := interceptor.DoAppend(ctx, waiterMsg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			appendCount.Add(1)
			return newTestMessageID(11), nil
		})
		waiterDone <- appendResult{id: msgID, err: err}
	}()

	select {
	case result := <-waiterDone:
		t.Fatalf("waiter returned before owner completed: %+v", result)
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseOwner)
	ownerResult := <-ownerDone
	waiterResult := <-waiterDone
	require.NoError(t, ownerResult.err)
	require.NoError(t, waiterResult.err)
	require.True(t, ownerResult.id.EQ(waiterResult.id))
	require.Equal(t, int32(1), appendCount.Load())
}

// Append failure releases the key so the retry can re-own it. NOTE: this
// encodes the DOCUMENTED limitation for ambiguous failures — if the WAL landed
// the write despite returning an error, the retry duplicates it (see the
// KNOWN LIMITATION comment in appendIdempotentMessage); live reconciliation
// from the recovery-side observer is the follow-up that closes it.
func TestInterceptorOwnerAppendFailureAllowsRetry(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	appendErr := errors.New("append failed")
	appendCount := 0

	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err := interceptor.DoAppend(ctx, newIdempotentInsertMessage(t, "v1", "key-retry"), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		return nil, appendErr
	})
	require.ErrorIs(t, err, appendErr)
	require.Equal(t, 0, testWindow(t, interceptor, "v1").Len())
	require.Equal(t, 0, testWindow(t, interceptor, "v1").InflightLen())

	ctx = utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	msgID, err := interceptor.DoAppend(ctx, newIdempotentInsertMessage(t, "v1", "key-retry"), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(10), nil
	})
	require.NoError(t, err)
	require.True(t, newTestMessageID(10).EQ(msgID))
	require.Equal(t, 2, appendCount)
}

func TestInterceptorIgnoresTxnBody(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	msg := newIdempotentInsertMessage(t, "v1", "key-1").
		WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: 10})

	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	appendCount := 0
	_, err := interceptor.DoAppend(ctx, msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		return newTestMessageID(10), nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, appendCount)
	require.Equal(t, 0, testWindow(t, interceptor, "v1").Len())
}

func TestInterceptorPassesThroughTxnBodyWithoutIdempotencyKey(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	msg := newIdempotentInsertMessage(t, "v1", "").
		WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: 10})

	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	appendCount := 0
	msgID, err := interceptor.DoAppend(ctx, msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		return newTestMessageID(10), nil
	})
	require.NoError(t, err)
	require.True(t, newTestMessageID(10).EQ(msgID))
	require.Equal(t, 1, appendCount)
	require.Nil(t, interceptor.txnInsertResultBuffers.Build(msg))
}

func TestInterceptorTxnCommitAssemblesInsertResultsFromBody(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	txnCtx := message.TxnContext{TxnID: 1, Keepalive: 10}
	body1 := newIdempotentInsertMessageWithInsertResult(t, "v1", "", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{100}}},
		},
	}).WithTxnContext(txnCtx)
	body2 := newIdempotentInsertMessageWithInsertResult(t, "v1", "", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{2, 1},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{102, 101}}},
		},
	}).WithTxnContext(txnCtx)
	commit := message.NewCommitTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{}).
		WithBody(&message.CommitTxnMessageBody{}).
		WithIdempotencyKey("txn-key").
		MustBuildMutable().
		WithTxnContext(txnCtx)

	appendCount := 0
	append := func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(int64(10 + appendCount)), nil
	}

	_, err := interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), body1, append)
	require.NoError(t, err)
	_, err = interceptor.DoAppend(utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{}), body2, append)
	require.NoError(t, err)
	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err = interceptor.DoAppend(ctx, commit, append)
	require.NoError(t, err)
	require.Equal(t, 3, appendCount)

	ctx = utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err = interceptor.DoAppend(ctx, commit, append)
	require.NoError(t, err)
	require.Equal(t, 3, appendCount)
	extra := utility.GetExtraAppendResult(ctx).Extra.(*messagespb.IdempotentInsertResult)
	require.Equal(t, []uint32{0, 2, 1}, extra.GetRowOffsets())
	require.Equal(t, []int64{100, 102, 101}, extra.GetIds().GetIntId().GetData())
}

func TestInterceptorTxnCommitAppendFailureClearsBuffer(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	txnCtx := message.TxnContext{TxnID: 1, Keepalive: 10}
	body := newIdempotentInsertMessageWithInsertResult(t, "v1", "", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{100}}},
		},
	}).WithTxnContext(txnCtx)
	commit := message.NewCommitTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{}).
		WithBody(&message.CommitTxnMessageBody{}).
		WithIdempotencyKey("txn-key").
		MustBuildMutable().
		WithTxnContext(txnCtx)

	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err := interceptor.DoAppend(ctx, body, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		return newTestMessageID(10), nil
	})
	require.NoError(t, err)
	require.NotNil(t, interceptor.txnInsertResultBuffers.Build(body))

	appendErr := errors.New("commit append failed")
	ctx = utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err = interceptor.DoAppend(ctx, commit, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return nil, appendErr
	})
	require.ErrorIs(t, err, appendErr)

	// The owner failed to append the commit; the buffered body results must be
	// dropped so the txn buffer does not leak, and the window slot must be
	// released so a retry can re-own the key.
	require.Nil(t, interceptor.txnInsertResultBuffers.Build(body))
	require.Equal(t, 0, testWindow(t, interceptor, "v1").InflightLen())
	require.Equal(t, 0, testWindow(t, interceptor, "v1").Len())
}

func TestInterceptorConcurrentDuplicateTxnCommitKeepsInsertIDs(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	txnCtx := message.TxnContext{TxnID: 1, Keepalive: 10}
	body := newIdempotentInsertMessageWithInsertResult(t, "v1", "", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{100}}}},
	}).WithTxnContext(txnCtx)
	newCommit := func() message.MutableMessage {
		return message.NewCommitTxnMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(&message.CommitTxnMessageHeader{}).
			WithBody(&message.CommitTxnMessageBody{}).
			WithIdempotencyKey("txn-key").
			MustBuildMutable().
			WithTxnContext(txnCtx)
	}

	// Buffer the txn body insert result that the commit must assemble.
	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err := interceptor.DoAppend(ctx, body, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		return newTestMessageID(10), nil
	})
	require.NoError(t, err)

	ownerCommit := newCommit()
	waiterCommit := newCommit()
	ownerStarted := make(chan struct{})
	releaseOwner := make(chan struct{})
	ownerDone := make(chan appendResult, 1)
	waiterDone := make(chan appendResult, 1)
	waiterCtx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})

	go func() {
		c := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
		msgID, err := interceptor.DoAppend(c, ownerCommit, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			close(ownerStarted)
			<-releaseOwner
			utility.ReplaceAppendResultTimeTick(ctx, 100)
			utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
			return newTestMessageID(11), nil
		})
		ownerDone <- appendResult{id: msgID, err: err}
	}()

	select {
	case <-ownerStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("owner commit append did not start")
	}

	go func() {
		msgID, err := interceptor.DoAppend(waiterCtx, waiterCommit, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			return newTestMessageID(99), nil
		})
		waiterDone <- appendResult{id: msgID, err: err}
	}()

	// The duplicate waiter must block on the owner, not return early.
	select {
	case result := <-waiterDone:
		t.Fatalf("waiter returned before owner completed: %+v", result)
	case <-time.After(50 * time.Millisecond):
	}

	// While the owner is still in-flight (its Build already captured the buffered
	// result, its defer Remove has not yet run), a concurrent duplicate waiter must
	// NOT clear the shared txn buffer the owner depends on. If it does, a different
	// interleaving (waiter Remove before owner Build) would make the owner store a
	// SummaryEntry with no insert IDs.
	require.NotNil(t, interceptor.txnInsertResultBuffers.Build(ownerCommit),
		"duplicate waiter must not remove the in-flight owner's txn insert-result buffer")

	close(releaseOwner)
	ownerResult := <-ownerDone
	waiterResult := <-waiterDone
	require.NoError(t, ownerResult.err)
	require.NoError(t, waiterResult.err)
	require.True(t, ownerResult.id.EQ(waiterResult.id))

	// Both the owner and the duplicate must report the assembled insert IDs.
	extra := utility.GetExtraAppendResult(waiterCtx).Extra.(*messagespb.IdempotentInsertResult)
	require.Equal(t, []uint32{0}, extra.GetRowOffsets())
	require.Equal(t, []int64{100}, extra.GetIds().GetIntId().GetData())
}

func TestFillDuplicateResultClearsStaleExtra(t *testing.T) {
	stale := &messagespb.IdempotentInsertResult{RowOffsets: []uint32{9}}
	extra := &utility.ExtraAppendResult{Extra: stale}
	ctx := utility.WithExtraAppendResult(context.Background(), extra)

	// A keyed duplicate that committed without an idempotent insert payload.
	entry := &idempotencyview.Record{
		SourceMessageID:        message.MustMarshalMessageID(newTestMessageID(10)),
		SourceTimeTick:         100,
		LastConfirmedMessageID: message.MustMarshalMessageID(newTestMessageID(9)),
		IdempotencyKey:         "key-1",
	}
	msgID, err := fillDuplicateResult(ctx, entry)
	require.NoError(t, err)
	require.True(t, newTestMessageID(10).EQ(msgID))
	require.Equal(t, uint64(100), extra.TimeTick)
	require.Nil(t, extra.Extra, "stale extra must be cleared when the duplicate carries no insert result")
	require.True(t, newTestMessageID(9).EQ(extra.LastConfirmedMessageID))
}

func TestTxnInsertResultBufferReclaimsUntrackedTxn(t *testing.T) {
	active := map[message.TxnID]bool{1: true}
	// No MVCC timetick provider: infinite-keepalive txns can never be reclaimed
	// by timetick expiry, so liveness is the only thing that can reclaim them.
	buffers := idempotencyutils.NewTxnInsertResultBuffers(nil, func(txnID message.TxnID) bool {
		return active[txnID]
	})
	txnCtx := message.TxnContext{TxnID: 1, Keepalive: message.TxnKeepaliveInfinite}
	body := newIdempotentInsertMessageWithInsertResult(t, "v1", "", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{100}}}},
	}).WithTxnContext(txnCtx)

	buffers.Add(body, &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{100}}}},
	}, 0)
	require.NotNil(t, buffers.Build(body))

	// The txn session vanished (e.g. FailTxnAtVChannel on failover)
	// without a commit/rollback message reaching the interceptor.
	active[1] = false
	require.Nil(t, buffers.Build(body))
}

func TestInterceptorClearsExpiredTxnInsertResults(t *testing.T) {
	baseTimeTick := tsoutil.ComposeTS(1000, 0)
	keepalive := 10 * time.Millisecond
	mvccManager := mvcc.NewMVCCManager(baseTimeTick)
	mvccManager.ApplyRecoveryBarrier("v1", baseTimeTick)
	interceptor := newIdempotencyInterceptorWithParam(WindowConfig{}, &interceptors.InterceptorBuildParam{
		MVCCManager: mvccManager,
	})
	txnCtx := message.TxnContext{TxnID: 1, Keepalive: keepalive}
	body := newIdempotentInsertMessageWithInsertResult(t, "v1", "txn-key", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{100}}},
		},
	}).WithTxnContext(txnCtx)

	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err := interceptor.DoAppend(ctx, body, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		utility.ReplaceAppendResultTimeTick(ctx, baseTimeTick)
		return newTestMessageID(10), nil
	})
	require.NoError(t, err)
	require.NotNil(t, interceptor.txnInsertResultBuffers.Build(body))

	expiredTimeTick := tsoutil.AddPhysicalDurationOnTs(baseTimeTick, keepalive)
	mvccManager.UpdateMVCC(newIdempotentInsertMessage(t, "v1", "").WithTimeTick(expiredTimeTick))
	require.Nil(t, interceptor.txnInsertResultBuffers.Build(body))
}

func TestInterceptorClearsExpiredTxnInsertResultsOnIdleChannel(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(t)
	baseTimeTick := tsoutil.ComposeTS(1000, 0)
	keepalive := 10 * time.Millisecond
	mvccManager := mvcc.NewMVCCManager(baseTimeTick)
	mvccManager.ApplyRecoveryBarrier("v1", baseTimeTick)
	txnManager := txn.NewTxnManager(types.PChannelInfo{Name: "idle-mvcc"}, nil)
	t.Cleanup(func() {
		txnManager.FailTxnAtVChannel("", 1)
		require.NoError(t, txnManager.GracefulClose(context.Background()))
	})
	interceptor := newIdempotencyInterceptorWithParam(WindowConfig{}, &interceptors.InterceptorBuildParam{
		MVCCManager: mvccManager,
		TxnManager:  txnManager,
	})
	begin, err := message.AsMutableBeginTxnMessageV2(message.NewBeginTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{KeepaliveMilliseconds: keepalive.Milliseconds()}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().WithTimeTick(baseTimeTick))
	require.NoError(t, err)
	session, err := txnManager.BeginNewTxn(context.Background(), begin)
	require.NoError(t, err)
	body := newIdempotentInsertMessageWithInsertResult(t, "v1", "txn-key", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{100}}},
		},
	}).WithTxnContext(session.TxnContext())

	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err = interceptor.DoAppend(ctx, body, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		require.NoError(t, session.AddNewMessage(ctx, baseTimeTick))
		session.AddNewMessageDoneAndKeepalive(msg.WithTimeTick(baseTimeTick).WithLastConfirmedUseMessageID().IntoImmutableMessage(newTestMessageID(10)))
		utility.ReplaceAppendResultTimeTick(ctx, baseTimeTick)
		return newTestMessageID(10), nil
	})
	require.NoError(t, err)
	require.NotNil(t, interceptor.txnInsertResultBuffers.Build(body))

	expiredTimeTick := tsoutil.AddPhysicalDurationOnTs(baseTimeTick, keepalive)
	txnManager.CleanupTxnUntil(expiredTimeTick - 1)
	require.NotNil(t, interceptor.txnInsertResultBuffers.Build(body))
	// The timetick interceptor expires txn sessions independently of retained
	// MVCC. The next buffer operation reclaims the expired session's results.
	txnManager.CleanupTxnUntil(expiredTimeTick)
	mvccManager.UpdateMVCC(message.NewTimeTickMessageBuilderV1().WithAllVChannel().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&message.TimeTickMsg{}).MustBuildMutable().WithTimeTick(expiredTimeTick))
	require.Equal(t, baseTimeTick, mvccManager.GetMVCCOfVChannel("v1").Timetick)
	require.Equal(t, expiredTimeTick, mvccManager.GetConfirmedTimeTick())
	_, err = txnManager.GetSessionOfTxn(session.TxnContext().TxnID)
	require.Error(t, err)
	require.Nil(t, interceptor.txnInsertResultBuffers.Build(body))
}

func TestInterceptorKeylessPassThrough(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	msg := newIdempotentInsertMessage(t, "v1", "")

	appendCount := 0
	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err := interceptor.DoAppend(ctx, msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		return newTestMessageID(int64(10 + appendCount)), nil
	})
	require.NoError(t, err)

	_, err = interceptor.DoAppend(ctx, msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		return newTestMessageID(int64(10 + appendCount)), nil
	})
	require.NoError(t, err)
	require.Equal(t, 2, appendCount)
	require.Equal(t, 0, testWindow(t, interceptor, "v1").Len())
}

func TestInterceptorRejectsLongIdempotencyProperties(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{MaxKeyLength: 4})

	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err := interceptor.DoAppend(ctx, newIdempotentInsertMessage(t, "v1", "too-long"), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return newTestMessageID(10), nil
	})
	require.Error(t, err)
	require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_INVAILD_ARGUMENT, status.AsStreamingError(err).Code)
	require.Contains(t, err.Error(), "idempotency key length")
}

func TestInterceptorMalformedIdempotencyErrors(t *testing.T) {
	interceptor := newInterceptor(WindowConfig{})
	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})

	_, err := interceptor.DoAppend(ctx, newIdempotentInsertMessageWithInsertResult(t, "v1", "", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10}}},
		},
	}), func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return newTestMessageID(10), nil
	})
	require.Error(t, err)
	require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_INVAILD_ARGUMENT, status.AsStreamingError(err).Code)
	require.Contains(t, err.Error(), "idempotency insert result header requires idempotency key")

	msg := newIdempotentInsertMessageWithInsertResult(t, "v1", "key", &messagespb.IdempotentInsertResult{
		RowOffsets: []uint32{0, 1},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10}}},
		},
	})
	_, err = interceptor.DoAppend(ctx, msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return newTestMessageID(10), nil
	})
	require.Error(t, err)
	require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_INVAILD_ARGUMENT, status.AsStreamingError(err).Code)
	require.Contains(t, err.Error(), "malformed idempotency insert result header")
}

func TestInterceptorIdempotencyMetrics(t *testing.T) {
	paramtable.Init()
	msg := newIdempotentInsertMessage(t, "metrics-v1", "key-1")
	probe := NewWindow(WindowConfig{})
	probeBegin := probe.Begin("key-1", nil)
	require.Equal(t, BeginDecisionOwner, probeBegin.Decision)
	completed, _ := probe.Complete(probeBegin.Pending, CommitResult{
		CommitTimeTick:         100,
		MessageID:              newTestMessageID(10).IntoProto(),
		LastConfirmedMessageID: newTestMessageID(9).IntoProto(),
	}, nil)
	require.True(t, completed)
	require.Positive(t, probe.bytes)
	probeNext := NewWindow(WindowConfig{})
	probeNextBegin := probeNext.Begin("key-2", nil)
	require.Equal(t, BeginDecisionOwner, probeNextBegin.Decision)
	completed, _ = probeNext.Complete(probeNextBegin.Pending, CommitResult{
		CommitTimeTick:         110,
		MessageID:              newTestMessageID(11).IntoProto(),
		LastConfirmedMessageID: newTestMessageID(10).IntoProto(),
	}, nil)
	require.True(t, completed)
	maxBytes := probe.bytes
	if probeNext.bytes > maxBytes {
		maxBytes = probeNext.bytes
	}

	interceptor := newInterceptor(WindowConfig{MaxSize: maxBytes})
	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})

	nodeID := paramtable.GetStringNodeID()
	vchannel := msg.VChannel()
	entryGauge := metrics.WALIdempotencyWindowEntries.WithLabelValues(nodeID, vchannel)
	inflightGauge := metrics.WALIdempotencyWindowInflight.WithLabelValues(nodeID, vchannel)
	duplicateCounter := metrics.WALIdempotencyDuplicateTotal.WithLabelValues(nodeID, vchannel)
	evictionCounter := metrics.WALIdempotencyEvictionTotal.WithLabelValues(nodeID, vchannel)
	duplicateBefore := testutil.ToFloat64(duplicateCounter)
	evictionBefore := testutil.ToFloat64(evictionCounter)

	_, err := interceptor.DoAppend(ctx, msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(10), nil
	})
	require.NoError(t, err)
	require.Equal(t, float64(1), testutil.ToFloat64(entryGauge))
	require.Equal(t, float64(0), testutil.ToFloat64(inflightGauge))

	_, err = interceptor.DoAppend(ctx, msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return newTestMessageID(11), nil
	})
	require.NoError(t, err)
	require.Equal(t, duplicateBefore+1, testutil.ToFloat64(duplicateCounter))

	next := newIdempotentInsertMessage(t, "metrics-v1", "key-2")
	_, err = interceptor.DoAppend(ctx, next, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		utility.ReplaceAppendResultTimeTick(ctx, 110)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(10))
		return newTestMessageID(11), nil
	})
	require.NoError(t, err)
	require.Equal(t, float64(1), testutil.ToFloat64(entryGauge))
	require.Equal(t, evictionBefore+1, testutil.ToFloat64(evictionCounter))
}

func TestInterceptorCloseDeletesWindowMetrics(t *testing.T) {
	paramtable.Init()
	interceptor := newInterceptor(WindowConfig{})
	msg := newIdempotentInsertMessage(t, "metrics-teardown-v1", "key-teardown")
	ctx := utility.WithExtraAppendResult(context.Background(), &utility.ExtraAppendResult{})
	_, err := interceptor.DoAppend(ctx, msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		utility.ReplaceAppendResultTimeTick(ctx, 100)
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(9))
		return newTestMessageID(10), nil
	})
	require.NoError(t, err)

	before := testutil.CollectAndCount(metrics.WALIdempotencyWindowEntries)
	require.Positive(t, before)
	interceptor.Close()
	after := testutil.CollectAndCount(metrics.WALIdempotencyWindowEntries)
	require.Equal(t, before-1, after, "interceptor Close must delete the vchannel's window metric series")
}

func TestInterceptorOrderShortCircuitsDownstreamOnDuplicate(t *testing.T) {
	idempotencyInterceptor := newInterceptor(WindowConfig{})
	redo := &recordingAppendInterceptor{}
	timetick := &recordingAppendInterceptor{}
	shard := &recordingAppendInterceptor{}
	chain := interceptors.NewChainedInterceptor(idempotencyInterceptor, redo, timetick, shard)
	defer chain.Close()
	<-chain.Ready()

	appendCount := 0
	finalAppend := func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		msgID := newTestMessageID(int64(10 + appendCount))
		utility.ReplaceAppendResultTimeTick(ctx, uint64(100+appendCount))
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(int64(9+appendCount)))
		return msgID, nil
	}

	msg := newIdempotentInsertMessage(t, "v1", "key-1")
	ctx := newAppendTestContext(msg)
	firstID, err := chain.DoAppend(ctx, msg, finalAppend)
	require.NoError(t, err)
	require.True(t, newTestMessageID(11).EQ(firstID))
	require.Equal(t, 1, appendCount)
	require.Equal(t, 1, redo.calls)
	require.Equal(t, 1, timetick.calls)
	require.Equal(t, 1, shard.calls)

	ctx = newAppendTestContext(msg)
	duplicateID, err := chain.DoAppend(ctx, msg, finalAppend)
	require.NoError(t, err)
	require.True(t, firstID.EQ(duplicateID))
	require.Equal(t, 1, appendCount)
	require.Equal(t, 1, redo.calls)
	require.Equal(t, 1, timetick.calls)
	require.Equal(t, 1, shard.calls)

	passThrough := message.NewDeleteMessageBuilderV1().
		WithVChannel("v1").
		WithHeader(&message.DeleteMessageHeader{CollectionId: 1}).
		WithBody(&msgpb.DeleteRequest{CollectionID: 1}).
		MustBuildMutable()
	ctx = newAppendTestContext(passThrough)
	_, err = chain.DoAppend(ctx, passThrough, finalAppend)
	require.NoError(t, err)
	require.Equal(t, 2, appendCount)
	require.Equal(t, 2, redo.calls)
	require.Equal(t, 2, timetick.calls)
	require.Equal(t, 2, shard.calls)
}

func TestInterceptorChainSecondaryNativeDuplicateReachesReplicateGate(t *testing.T) {
	manager := mock_replicates.NewMockReplicatesManager(t)
	role := replicateutil.RolePrimary
	replicateGateCalls := 0
	manager.EXPECT().Role().RunAndReturn(func() replicateutil.Role {
		return role
	}).Maybe()
	manager.EXPECT().BeginReplicateMessage(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, msg message.MutableMessage) (replicates.ReplicateAcker, error) {
			replicateGateCalls++
			if role == replicateutil.RoleSecondary {
				return nil, status.NewReplicateViolation("non-replicate message cannot be received in secondary role")
			}
			return nil, replicates.ErrNotHandledByReplicateManager
		},
	).Maybe()

	idempotencyInterceptor := newIdempotencyInterceptorWithParam(WindowConfig{}, &interceptors.InterceptorBuildParam{
		ReplicateManager: manager,
	})
	replicateInterceptor := replicate.NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{
		ReplicateManager: manager,
	})
	chain := interceptors.NewChainedInterceptor(idempotencyInterceptor, replicateInterceptor)
	defer chain.Close()
	<-chain.Ready()

	appendCount := 0
	finalAppend := func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendCount++
		utility.ReplaceAppendResultTimeTick(ctx, uint64(100+appendCount))
		utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(int64(9+appendCount)))
		return newTestMessageID(int64(10 + appendCount)), nil
	}

	msg := newIdempotentInsertMessage(t, "v1", "key-1")
	_, err := chain.DoAppend(newAppendTestContext(msg), msg, finalAppend)
	require.NoError(t, err)
	require.Equal(t, 1, appendCount)
	require.Equal(t, 1, replicateGateCalls)

	role = replicateutil.RoleSecondary
	_, err = chain.DoAppend(newAppendTestContext(msg), msg, finalAppend)
	require.Error(t, err)
	sErr := status.AsStreamingError(err)
	require.NotNil(t, sErr)
	require.True(t, sErr.IsReplicateViolation())
	require.Equal(t, 1, appendCount)
	require.Equal(t, 2, replicateGateCalls)
}

func newAppendTestContext(msg message.MutableMessage) context.Context {
	mw := metricsutil.NewWriteMetrics(types.PChannelInfo{Name: msg.PChannel()}, message.WALNameRocksmq)
	ctx := utility.WithAppendMetricsContext(context.Background(), mw.StartAppend(msg))
	return utility.WithExtraAppendResult(ctx, &utility.ExtraAppendResult{})
}

func newIdempotentInsertMessage(t *testing.T, vchannel string, key string) message.MutableMessage {
	t.Helper()
	return newIdempotentInsertMessageWithInsertResult(t, vchannel, key, nil)
}

func newIdempotentInsertMessageWithInsertResult(t *testing.T, vchannel string, key string, extra *messagespb.IdempotentInsertResult) message.MutableMessage {
	t.Helper()
	header := &message.InsertMessageHeader{
		CollectionId: 1,
	}
	message.SetInsertHeaderIdempotentInsertResult(header, extra)
	return message.NewInsertMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(header).
		WithBody(&msgpb.InsertRequest{CollectionID: 1}).
		WithIdempotencyKey(message.IdempotencyKey(key)).
		MustBuildMutable()
}

var registerTestMessageIDOnce sync.Once

func newTestMessageID(id int64) message.MessageID {
	registerTestMessageIDOnce.Do(func() {
		message.RegisterMessageIDUnmsarshaler(message.WALNameTest, func(data string) (message.MessageID, error) {
			id, err := strconv.ParseInt(data, 10, 64)
			if err != nil {
				return nil, err
			}
			return testMessageID(id), nil
		})
	})
	return testMessageID(id)
}

type recordingAppendInterceptor struct {
	calls int
}

func (i *recordingAppendInterceptor) DoAppend(ctx context.Context, msg message.MutableMessage, append interceptors.Append) (message.MessageID, error) {
	i.calls++
	return append(ctx, msg)
}

func (i *recordingAppendInterceptor) Close() {}

type appendResult struct {
	id  message.MessageID
	err error
}

type testMessageID int64

func (id testMessageID) WALName() message.WALName {
	return message.WALNameTest
}

func (id testMessageID) LT(other message.MessageID) bool {
	return id < other.(testMessageID)
}

func (id testMessageID) LTE(other message.MessageID) bool {
	return id <= other.(testMessageID)
}

func (id testMessageID) EQ(other message.MessageID) bool {
	return id == other.(testMessageID)
}

func (id testMessageID) Marshal() string {
	return strconv.FormatInt(int64(id), 10)
}

func (id testMessageID) IntoProto() *commonpb.MessageID {
	return &commonpb.MessageID{
		Id:      id.Marshal(),
		WALName: commonpb.WALName(id.WALName()),
	}
}

func (id testMessageID) String() string {
	return id.Marshal()
}

func TestReplicatedSplitActivationFirstAckRequiresLocalAdoption(t *testing.T) {
	ctx := t.Context()
	store := mock_kv.NewMockMetaKv(t)
	resource.InitForTest(t, resource.OptMetaKV(store))
	impl := newInterceptor(WindowConfig{})
	defer impl.Close()
	h := &message.ActivateSplitMessageHeader{
		CollectionId: 1, SplitTaskId: 2, FenceTimeTick: 99,
		SourceVchannel: "p1_1v0", TargetVchannels: []string{"p2_1v1", "p3_1v2"},
	}
	const control = "p0_vcchan"
	task := &datapb.ShardSplitTaskInfo{
		CollectionId: 1, TaskId: 2, SourceVchannel: h.SourceVchannel, TargetVchannels: h.TargetVchannels,
		State: datapb.ShardSplitTaskState_ShardSplitFencing, FenceTimeTick: 55,
	}
	makeMsg := func(vc string) message.MutableMessage {
		return withTestReplicateHeader(message.NewActivateSplitMessageBuilderV2().WithVChannel(vc).WithHeader(h).WithBody(&message.ActivateSplitMessageBody{}).MustBuildMutable())
	}
	expectTask := func() {
		raw, err := proto.Marshal(task)
		require.NoError(t, err)
		store.EXPECT().Load(ctx, metautil.ShardSplitTaskKey(1, 2)).Return(string(raw), nil).Once()
	}
	for _, vc := range []string{control, h.SourceVchannel} {
		expectTask()
		_, err := impl.DoAppend(ctx, makeMsg(vc), func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("unadopted activation reached WAL")
			return nil, nil
		})
		require.True(t, status.AsStreamingError(err).IsSplitAdoptionPending())
	}
	task.State = datapb.ShardSplitTaskState_ShardSplitActivating
	task.TargetDataviewVersion = &viewpb.DataVersion{}
	expectTask()
	id, err := impl.DoAppend(ctx, makeMsg(control), func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		require.Equal(t, uint64(55), message.MustAsMutableActivateSplitMessageV2(m).Header().FenceTimeTick)
		require.Equal(t, uint64(55), m.BarrierTimeTick())
		return newTestMessageID(10), nil
	})
	require.NoError(t, err)
	require.True(t, newTestMessageID(10).EQ(id))
	expectTask()
	source := makeMsg(h.SourceVchannel)
	require.NoError(t, bindReplicatedActivationFence(ctx, source))
	require.Equal(t, uint64(55), message.MustAsMutableActivateSplitMessageV2(source).Header().FenceTimeTick)
	// The target reads the seed and local fence together in activateSplit.
	require.NoError(t, bindReplicatedActivationFence(ctx, makeMsg(h.TargetVchannels[0])))
}
