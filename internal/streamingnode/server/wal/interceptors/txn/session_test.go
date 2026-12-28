package txn

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestMain(m *testing.M) {
	paramtable.Init()
	m.Run()
}

func TestFlushAbortsRecoveredReplicaSessionsByVChannel(t *testing.T) {
	resource.InitForTest(t)
	builders := make(map[message.TxnID]*message.ImmutableTxnMessageBuilder)
	for id, vchannel := range []string{"v1", "v2"} {
		begin := message.NewBeginTxnMessageBuilderV2().WithVChannel(vchannel).
			WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable().
			WithTxnContext(message.TxnContext{TxnID: message.TxnID(id + 1), Keepalive: message.TxnKeepaliveInfinite}).
			WithTimeTick(1).WithLastConfirmedUseMessageID().
			WithReplicateHeader(&message.ReplicateHeader{ClusterID: "source", MessageID: walimplstest.NewTestMessageID(1), LastConfirmedMessageID: walimplstest.NewTestMessageID(0), TimeTick: 10, VChannel: vchannel}).
			IntoImmutableMessage(walimplstest.NewTestMessageID(1))
		builders[message.TxnID(id+1)] = message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin))
	}
	m := NewTxnManager(types.PChannelInfo{Name: "test"}, builders)
	cleaned := make(map[message.TxnID]int)
	for id := range builders {
		session, err := m.GetSessionOfTxn(id)
		require.NoError(t, err)
		session.RegisterCleanup(func() { cleaned[id]++ }, 1)
	}
	first := m.sessions[1]
	m.FailTxnAtVChannel("v1", 1)
	require.Equal(t, message.TxnStateRollbacked, first.State())
	require.True(t, first.IsExpiredOrDone(1), "LastConfirmedMessageID must be able to pass the aborted infinite-lease txn")
	require.Equal(t, 1, cleaned[1])
	require.Zero(t, cleaned[2])
	require.Len(t, m.sessions, 1)
	_, expiredErr := m.GetSessionOfTxn(1)
	require.True(t, status.AsStreamingError(expiredErr).IsTxnExpired())
	select {
	case <-m.RecoverDone():
		t.Fatal("the other VChannel still has a recovered transaction")
	default:
	}
	closing := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() { closing <- m.GracefulClose(ctx) }()
	require.Eventually(t, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.closed != nil
	}, time.Second, time.Millisecond)
	m.FailTxnAtVChannel("", 1)
	require.Equal(t, 1, cleaned[2])
	require.Empty(t, m.sessions)
	select {
	case <-m.RecoverDone():
	default:
		t.Fatal("flush must release the recovered-segment flush barrier")
	}
	m.FailTxnAtVChannel("", 1)
	require.Equal(t, map[message.TxnID]int{1: 1, 2: 1}, cleaned)
	require.NoError(t, <-closing, "flush must wake a concurrently closing manager")
}

func TestSession(t *testing.T) {
	resource.InitForTest(t)
	ctx := context.Background()

	m := NewTxnManager(types.PChannelInfo{Name: "test"}, nil)
	<-m.RecoverDone()
	session, err := m.BeginNewTxn(ctx, newBeginTxnMessage(0, 10*time.Millisecond))
	assert.Equal(t, session.VChannel(), "v1")
	assert.Equal(t, session.State(), message.TxnStateInFlight)
	assert.NotNil(t, session)
	assert.NoError(t, err)

	// Test add new message
	expiredTs := tsoutil.AddPhysicalDurationOnTs(0, 10*time.Millisecond)
	err = session.AddNewMessage(ctx, expiredTs)
	assert.Error(t, err)
	serr := status.AsStreamingError(err)
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_TRANSACTION_EXPIRED, serr.Code)

	// Test add new message after expire, should expired forever.
	err = session.AddNewMessage(ctx, 0)
	assert.Error(t, err)
	serr = status.AsStreamingError(err)
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_TRANSACTION_EXPIRED, serr.Code)

	session, err = m.BeginNewTxn(ctx, newBeginTxnMessage(0, 10*time.Millisecond))
	assert.NoError(t, err)
	err = session.AddNewMessage(ctx, 0)
	assert.NoError(t, err)
	session.AddNewMessageDoneAndKeepalive(newTxnBodyMessage(0, message.MessageTypeInsert, 0))

	// Test Commit.
	err = session.RequestCommitAndWait(ctx, 0, 0)
	assert.NoError(t, err)
	assert.Equal(t, message.TxnStateOnCommit, session.state)
	session.CommitDone()
	assert.Equal(t, message.TxnStateCommitted, session.state)

	// Test Commit timeout.
	session, err = m.BeginNewTxn(ctx, newBeginTxnMessage(0, 10*time.Millisecond))
	assert.NoError(t, err)
	err = session.AddNewMessage(ctx, 0)
	assert.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	err = session.RequestCommitAndWait(ctx, 0, 0)
	assert.Error(t, err)
	assert.ErrorIs(t, err, context.DeadlineExceeded)

	// A prepared Commit cannot become retryable merely because its TTL passed.
	err = session.RequestCommitAndWait(ctx, expiredTs, 0)
	assert.Error(t, err)
	serr = status.AsStreamingError(err)
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_INVALID_TRANSACTION_STATE, serr.Code)

	// Test Rollback
	session, _ = m.BeginNewTxn(context.Background(), newBeginTxnMessage(0, 10*time.Millisecond))
	// Rollback expired.
	err = session.RequestRollback(context.Background(), expiredTs)
	assert.Error(t, err)
	serr = status.AsStreamingError(err)
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_TRANSACTION_EXPIRED, serr.Code)

	// Rollback success
	session, _ = m.BeginNewTxn(context.Background(), newBeginTxnMessage(0, 10*time.Millisecond))
	err = session.RequestRollback(context.Background(), 0)
	assert.NoError(t, err)
	assert.Equal(t, message.TxnStateOnRollback, session.state)
}

func TestManager(t *testing.T) {
	resource.InitForTest(t)
	m := NewTxnManager(types.PChannelInfo{Name: "test"}, nil)

	wg := &sync.WaitGroup{}

	wg.Add(20)
	count := atomic.NewInt32(20)
	for i := 0; i < 20; i++ {
		go func(i int) {
			defer wg.Done()
			session, err := m.BeginNewTxn(context.Background(), newBeginTxnMessage(0, time.Duration(i+1)*time.Millisecond))
			assert.NoError(t, err)
			assert.NotNil(t, session)

			session, err = m.GetSessionOfTxn(session.TxnContext().TxnID)
			assert.NoError(t, err)
			assert.NotNil(t, session)

			session.RegisterCleanup(func() {
				count.Dec()
			}, 0)
			switch i % 3 {
			case 0:
				require.NoError(t, session.AddNewMessage(context.Background(), 0))
				session.AddNewMessageDoneAndKeepalive(newTxnBodyMessage(0, message.MessageTypeInsert, 0))
				err := session.RequestCommitAndWait(context.Background(), 0, 0)
				session.CommitDone()
				assert.NoError(t, err)
			case 1:
				err := session.RequestRollback(context.Background(), 0)
				assert.NoError(t, err)
				session.RollbackDone()
			}
		}(i)
	}
	wg.Wait()

	closed := make(chan struct{})
	go func() {
		m.GracefulClose(context.Background())
		close(closed)
	}()

	select {
	case <-closed:
		t.Errorf("manager should not be closed")
	case <-time.After(10 * time.Millisecond):
	}

	expiredTs := tsoutil.AddPhysicalDurationOnTs(0, 10*time.Millisecond)
	m.CleanupTxnUntil(expiredTs)
	select {
	case <-closed:
		t.Errorf("manager should not be closed")
	case <-time.After(10 * time.Millisecond):
	}

	m.CleanupTxnUntil(tsoutil.AddPhysicalDurationOnTs(0, 20*time.Millisecond))
	select {
	case <-closed:
	case <-time.After(10 * time.Millisecond):
		t.Errorf("manager should be closed")
	}

	assert.Equal(t, int32(0), count.Load())
}

func TestManagerRecoverAndFailAll(t *testing.T) {
	resource.InitForTest(t)
	now := time.Now()
	beginMsg1 := newImmutableBeginTxnMessageWithVChannel("v1", 1, tsoutil.ComposeTSByTime(now), 10*time.Millisecond)
	beginMsg2 := newImmutableBeginTxnMessageWithVChannel("v2", 2, tsoutil.ComposeTSByTimeWithLogical(now, 1), 10*time.Millisecond)
	beginMsg3 := newImmutableBeginTxnMessageWithVChannel("v1", 3, tsoutil.ComposeTSByTimeWithLogical(now, 2), 10*time.Millisecond)
	builders := map[message.TxnID]*message.ImmutableTxnMessageBuilder{
		message.TxnID(1): message.NewImmutableTxnMessageBuilder(beginMsg1),
		message.TxnID(2): message.NewImmutableTxnMessageBuilder(beginMsg2),
		message.TxnID(3): message.NewImmutableTxnMessageBuilder(beginMsg3),
	}

	builders[message.TxnID(1)].Add(message.NewInsertMessageBuilderV1().
		WithVChannel("v1").
		WithHeader(&message.InsertMessageHeader{}).
		WithBody(&msgpb.InsertRequest{}).
		MustBuildMutable().
		WithTimeTick(tsoutil.ComposeTSByTimeWithLogical(now, 3)).
		WithLastConfirmedUseMessageID().
		WithTxnContext(message.TxnContext{
			TxnID:     message.TxnID(1),
			Keepalive: 10 * time.Millisecond,
		}).
		IntoImmutableMessage(rmq.NewRmqID(1)))

	m := NewTxnManager(types.PChannelInfo{Name: "test"}, builders)
	insertOnly, err := m.GetSessionOfTxn(1)
	require.NoError(t, err)
	require.True(t, insertOnly.IsInsertOnly(), "replayed Insert bodies preserve commit classification")
	empty, err := m.GetSessionOfTxn(2)
	require.NoError(t, err)
	require.False(t, empty.IsInsertOnly())
	select {
	case <-m.RecoverDone():
		t.Errorf("txn manager should not be recovered")
	case <-time.After(1 * time.Millisecond):
	}

	first := m.sessions[1]
	m.FailTxnAtVChannel("v1", 1)
	require.Equal(t, message.TxnStateRollbacked, first.State())
	require.True(t, first.IsExpiredOrDone(beginMsg1.TimeTick()), "force-fail must resolve the session without waiting for its lease")
	require.Equal(t, message.TxnStateInFlight, m.sessions[2].State())
	select {
	case <-m.RecoverDone():
		t.Errorf("txn manager should not be recovered")
	case <-time.After(1 * time.Millisecond):
	}
	m.FailTxnAtVChannel("v2", 1)
	<-m.RecoverDone()
}

func TestWithContext(t *testing.T) {
	session := &TxnSession{}
	ctx := WithTxnSession(context.Background(), session)

	session = GetTxnSessionFromContext(ctx)
	assert.NotNil(t, session)
}

func TestTxnSessionRejectCommitAdmission(t *testing.T) {
	metrics := metricsutil.NewTxnMetrics("p1")
	defer metrics.Close()
	session := newTxnSession("v1", message.TxnContext{TxnID: 1, Keepalive: time.Second}, 10, metrics.BeginTxn())
	cleanupCalled := atomic.NewInt32(0)
	session.RegisterCleanup(func() {
		cleanupCalled.Inc()
	}, 0)

	require.NoError(t, session.AddNewMessage(context.Background(), 10))
	session.AddNewMessageDoneAndKeepalive(newTxnBodyMessage(10, message.MessageTypeInsert, 0))
	err := session.RequestCommitAndWait(context.Background(), 11, 0)
	require.NoError(t, err)

	session.RejectCommit()
	require.Equal(t, message.TxnStateRollbacked, session.State())
	require.Equal(t, int32(1), cleanupCalled.Load())
	require.NotPanics(t, func() {
		session.Cleanup()
		session.Cleanup()
		session.Cleanup()
	})
	require.Equal(t, int32(1), cleanupCalled.Load())
}

func TestCommitRejectsEmptyTransactionAfterPendingAppends(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pending bool
		success bool
	}{
		{"empty", false, false},
		{"failed-body", true, false},
		{"successful-body", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			metrics := metricsutil.NewTxnMetrics("empty-commit-test")
			defer metrics.Close()
			session := newTxnSession("v", message.TxnContext{TxnID: 1, Keepalive: time.Second}, 10, metrics.BeginTxn())
			defer session.Cleanup()
			cleaned := atomic.NewInt32(0)
			session.RegisterCleanup(func() { cleaned.Inc() }, 10)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if tc.pending {
				require.NoError(t, session.AddNewMessage(ctx, 11))
			}
			done := make(chan error, 1)
			go func() { done <- session.RequestCommitAndWait(ctx, 12, 0) }()
			if tc.pending {
				require.Eventually(t, func() bool { return session.State() == message.TxnStateOnCommit }, time.Second, time.Millisecond)
				select {
				case <-done:
					t.Fatal("commit must wait for the admitted body")
				default:
				}
				if tc.success {
					session.AddNewMessageDoneAndKeepalive(newTxnBodyMessage(11, message.MessageTypeInsert, 0))
				} else {
					session.AddNewMessageFail()
				}
			}
			err := <-done
			if tc.success {
				require.NoError(t, err)
				require.True(t, session.IsInsertOnly())
				session.CommitDone()
			} else {
				require.ErrorContains(t, err, "cannot commit an empty transaction")
				require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_INVAILD_ARGUMENT, status.AsStreamingError(err).Code)
				require.Equal(t, message.TxnStateRollbacked, session.State())
			}
			require.EqualValues(t, 1, cleaned.Load())
		})
	}
}

func TestSuccessfulBodiesDetermineInsertOnlyCommit(t *testing.T) {
	insert := newTxnBodyMessage(11, message.MessageTypeInsert, 0)
	deleted := newTxnBodyMessage(11, message.MessageTypeDelete, 0)
	upsert := newTxnBodyMessage(11, message.MessageTypeUpsert, 0)
	replacement := newTxnBodyMessage(11, message.MessageTypeUpsert, 1)
	for _, tc := range []struct {
		name       string
		bodies     []message.ImmutableMessage
		insertOnly bool
	}{
		{"insert-only", []message.ImmutableMessage{insert, insert}, true},
		{"insert-delete", []message.ImmutableMessage{insert, deleted}, false},
		{"delete-insert", []message.ImmutableMessage{deleted, insert}, false},
		{"delete-only", []message.ImmutableMessage{deleted}, false},
		{"row-only-upsert", []message.ImmutableMessage{upsert, insert}, true},
		{"replacement-insert", []message.ImmutableMessage{replacement, insert}, false},
		{"replacement-row-only-upsert", []message.ImmutableMessage{replacement, upsert}, false},
		{"insert-replacement", []message.ImmutableMessage{insert, replacement}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			metrics := metricsutil.NewTxnMetrics("commit-classification-test")
			defer metrics.Close()
			session := newTxnSession("v", message.TxnContext{TxnID: 1, Keepalive: time.Second}, 10, metrics.BeginTxn())
			defer session.Cleanup()
			for _, body := range tc.bodies {
				require.NoError(t, session.AddNewMessage(t.Context(), 11))
				session.AddNewMessageDoneAndKeepalive(body)
			}
			// A failed append must not change the committed body classification.
			require.NoError(t, session.AddNewMessage(t.Context(), 12))
			session.AddNewMessageFail()
			require.NoError(t, session.RequestCommitAndWait(t.Context(), 13, 0))
			require.Equal(t, tc.insertOnly, session.IsInsertOnly())
			session.CommitDone()
			require.Equal(t, tc.insertOnly, session.IsInsertOnly(), "ACK projection retains classification after session cleanup")
		})
	}
}

func TestFailAllTransactions(t *testing.T) {
	resource.InitForTest(t)

	t.Run("RollbackWithNoSessions", func(t *testing.T) {
		m := NewTxnManager(types.PChannelInfo{Name: "test"}, nil)
		<-m.RecoverDone()

		// Should not panic and handle empty case
		m.FailTxnAtVChannel("", 1)
	})

	t.Run("RollbackWithActiveSessions", func(t *testing.T) {
		m := NewTxnManager(types.PChannelInfo{Name: "test"}, nil)
		<-m.RecoverDone()

		// Create 3 active sessions
		cleanupCalled := atomic.NewInt32(0)
		for i := 0; i < 3; i++ {
			session, err := m.BeginNewTxn(context.Background(), newBeginTxnMessage(0, 10*time.Second))
			assert.NoError(t, err)
			assert.NotNil(t, session)

			session.RegisterCleanup(func() {
				cleanupCalled.Inc()
			}, 0)
		}

		// Verify we have 3 active sessions
		m.mu.Lock()
		assert.Equal(t, 3, len(m.sessions))
		m.mu.Unlock()

		// Rollback all in-flight transactions
		m.FailTxnAtVChannel("", 1)

		// Verify all sessions are cleaned up
		m.mu.Lock()
		assert.Equal(t, 0, len(m.sessions))
		m.mu.Unlock()

		// Verify cleanup was called for all sessions
		assert.Equal(t, int32(3), cleanupCalled.Load())
	})

	t.Run("RollbackWithMixedSessionStates", func(t *testing.T) {
		m := NewTxnManager(types.PChannelInfo{Name: "test"}, nil)
		<-m.RecoverDone()

		cleanupCalled := atomic.NewInt32(0)

		// Create 3 sessions with different states
		// Session 1: in-flight
		session1, err := m.BeginNewTxn(context.Background(), newBeginTxnMessage(0, 10*time.Second))
		assert.NoError(t, err)
		session1.RegisterCleanup(func() {
			cleanupCalled.Inc()
		}, 0)

		// Session 2: committed (already done, should be removed from manager)
		session2, err := m.BeginNewTxn(context.Background(), newBeginTxnMessage(0, 10*time.Second))
		assert.NoError(t, err)
		session2.RegisterCleanup(func() {
			cleanupCalled.Inc()
		}, 0)
		require.NoError(t, session2.AddNewMessage(context.Background(), 0))
		session2.AddNewMessageDoneAndKeepalive(newTxnBodyMessage(0, message.MessageTypeInsert, 0))
		err = session2.RequestCommitAndWait(context.Background(), 0, 0)
		assert.NoError(t, err)
		session2.CommitDone()

		// Session 3: in-flight with messages added
		session3, err := m.BeginNewTxn(context.Background(), newBeginTxnMessage(0, 10*time.Second))
		assert.NoError(t, err)
		session3.RegisterCleanup(func() {
			cleanupCalled.Inc()
		}, 0)
		err = session3.AddNewMessage(context.Background(), 0)
		assert.NoError(t, err)
		session3.AddNewMessageDoneAndKeepalive(newTxnBodyMessage(0, message.MessageTypeInsert, 0))

		// Rollback all in-flight transactions
		m.FailTxnAtVChannel("", 1)

		require.Equal(t, message.TxnStateRollbacked, session1.State())
		require.Equal(t, message.TxnStateCommitted, session2.State())
		require.Equal(t, message.TxnStateRollbacked, session3.State())

		// Verify all sessions are cleaned up
		m.mu.Lock()
		assert.Equal(t, 0, len(m.sessions))
		m.mu.Unlock()

		// All 3 sessions should have cleanup called
		assert.Equal(t, int32(3), cleanupCalled.Load())
	})

	t.Run("RollbackWithRecoveredSessions", func(t *testing.T) {
		// Create a manager with recovered sessions
		now := time.Now()
		beginMsg1 := newImmutableBeginTxnMessageWithVChannel("v1", 1, tsoutil.ComposeTSByTime(now), 10*time.Minute)
		beginMsg2 := newImmutableBeginTxnMessageWithVChannel("v2", 2, tsoutil.ComposeTSByTimeWithLogical(now, 1), 10*time.Minute)

		builders := map[message.TxnID]*message.ImmutableTxnMessageBuilder{
			message.TxnID(1): message.NewImmutableTxnMessageBuilder(beginMsg1),
			message.TxnID(2): message.NewImmutableTxnMessageBuilder(beginMsg2),
		}

		m := NewTxnManager(types.PChannelInfo{Name: "test"}, builders)

		// RecoverDone should not be done yet
		select {
		case <-m.RecoverDone():
			t.Errorf("txn manager should not be recovered yet")
		case <-time.After(1 * time.Millisecond):
		}

		// Rollback all in-flight transactions
		m.FailTxnAtVChannel("", 1)

		// Verify all sessions are cleaned up
		m.mu.Lock()
		assert.Equal(t, 0, len(m.sessions))
		m.mu.Unlock()

		// RecoverDone should be signaled because all recovered sessions are cleaned
		select {
		case <-m.RecoverDone():
			// expected
		case <-time.After(100 * time.Millisecond):
			t.Errorf("txn manager should be recovered after rollback")
		}
	})
}

func TestManagerFromReplcateMessage(t *testing.T) {
	resource.InitForTest(t)
	manager := NewTxnManager(types.PChannelInfo{Name: "test"}, nil)
	immutableMsg := message.NewBeginTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{
			KeepaliveMilliseconds: 10 * time.Millisecond.Milliseconds(),
		}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().
		WithTimeTick(1).
		WithLastConfirmed(walimplstest.NewTestMessageID(1)).
		WithTxnContext(message.TxnContext{
			TxnID:     18,
			Keepalive: 10 * time.Millisecond,
		}).
		IntoImmutableMessage(walimplstest.NewTestMessageID(1))
	replicateMsg := message.MustNewReplicateMessage("test2", immutableMsg.IntoImmutableMessageProto()).WithTimeTick(2)

	session, err := manager.BeginNewTxn(context.Background(), message.MustAsMutableBeginTxnMessageV2(replicateMsg))
	assert.NoError(t, err)
	assert.NotNil(t, session)
	assert.Equal(t, message.TxnID(18), session.TxnContext().TxnID)
	assert.Equal(t, message.TxnKeepaliveInfinite, session.TxnContext().Keepalive)
}

func TestBeginNewTxnManagerClosed(t *testing.T) {
	// Covers BeginNewTxn lines 92-94: manager closed returns error
	resource.InitForTest(t)
	m := NewTxnManager(types.PChannelInfo{Name: "test"}, nil)
	<-m.RecoverDone()

	// Create an active session so GracefulClose doesn't complete immediately
	session, err := m.BeginNewTxn(context.Background(), newBeginTxnMessage(0, 10*time.Second))
	assert.NoError(t, err)
	assert.NotNil(t, session)

	// Start graceful close in background (won't complete because active session)
	closeCh := make(chan struct{})
	go func() {
		m.GracefulClose(context.Background())
		close(closeCh)
	}()
	time.Sleep(5 * time.Millisecond) // let GracefulClose set m.closed

	// Now BeginNewTxn should fail because manager is closed
	_, err = m.BeginNewTxn(context.Background(), newBeginTxnMessage(0, 10*time.Millisecond))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "manager closed")

	// Cleanup: expire the session so GracefulClose completes
	m.CleanupTxnUntil(tsoutil.AddPhysicalDurationOnTs(0, 20*time.Second))
	<-closeCh
}

func TestBuildTxnContextKeepaliveErrors(t *testing.T) {
	resource.InitForTest(t)

	t.Run("keepalive_zero_uses_default", func(t *testing.T) {
		// Covers buildTxnContext lines 112-115: keepalive == 0 uses default
		m := NewTxnManager(types.PChannelInfo{Name: "test"}, nil)
		<-m.RecoverDone()

		msg := newBeginTxnMessageWithKeepaliveMs("v1", 0, 0)
		session, err := m.BeginNewTxn(context.Background(), msg)
		assert.NoError(t, err)
		assert.NotNil(t, session)
		// Verify keepalive is set to default (not 0)
		assert.True(t, session.TxnContext().Keepalive > 0)
	})

	t.Run("keepalive_negative_returns_error", func(t *testing.T) {
		// Covers buildTxnContext lines 116-118: keepalive < 1ms returns error
		m := NewTxnManager(types.PChannelInfo{Name: "test"}, nil)
		<-m.RecoverDone()

		// Set keepalive to -1ms (negative value)
		msg := newBeginTxnMessageWithKeepaliveMs("v1", 0, -1)
		_, err := m.BeginNewTxn(context.Background(), msg)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "keepalive must be greater than 1ms")
	})
}

func TestGetSessionOfTxnNotFound(t *testing.T) {
	// Covers GetSessionOfTxn lines 185-187: txn not found
	resource.InitForTest(t)
	m := NewTxnManager(types.PChannelInfo{Name: "test"}, nil)
	<-m.RecoverDone()

	_, err := m.GetSessionOfTxn(message.TxnID(99999))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "not found")
}

func TestGracefulCloseNoSessions(t *testing.T) {
	// Covers GracefulClose lines 225-227: sessions == 0 when closed initialized
	resource.InitForTest(t)
	m := NewTxnManager(types.PChannelInfo{Name: "test"}, nil)
	<-m.RecoverDone()

	// GracefulClose with no active sessions should return immediately
	err := m.GracefulClose(context.Background())
	assert.NoError(t, err)
}

func TestGracefulCloseContextTimeout(t *testing.T) {
	// Covers GracefulClose lines 233-234: context done before close
	resource.InitForTest(t)
	m := NewTxnManager(types.PChannelInfo{Name: "test"}, nil)
	<-m.RecoverDone()

	// Create an active session
	session, err := m.BeginNewTxn(context.Background(), newBeginTxnMessage(0, 10*time.Second))
	assert.NoError(t, err)
	assert.NotNil(t, session)

	// GracefulClose with short timeout should return DeadlineExceeded
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	err = m.GracefulClose(ctx)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func newBeginTxnMessageWithKeepaliveMs(vchannel string, timetick uint64, keepaliveMs int64) message.MutableBeginTxnMessageV2 {
	msg := message.NewBeginTxnMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.BeginTxnMessageHeader{KeepaliveMilliseconds: keepaliveMs}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().
		WithTimeTick(timetick)
	beginTxnMsg, _ := message.AsMutableBeginTxnMessageV2(msg)
	return beginTxnMsg
}

func newBeginTxnMessage(timetick uint64, keepalive time.Duration) message.MutableBeginTxnMessageV2 {
	return newBeginTxnMessageWithVChannel("v1", timetick, keepalive)
}

func newBeginTxnMessageWithVChannel(vchannel string, timetick uint64, keepalive time.Duration) message.MutableBeginTxnMessageV2 {
	msg := message.NewBeginTxnMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.BeginTxnMessageHeader{KeepaliveMilliseconds: keepalive.Milliseconds()}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().
		WithTimeTick(timetick)

	beginTxnMsg, _ := message.AsMutableBeginTxnMessageV2(msg)
	return beginTxnMsg
}

func newImmutableBeginTxnMessageWithVChannel(vchannel string, txnID int64, timetick uint64, keepalive time.Duration) message.ImmutableBeginTxnMessageV2 {
	msg := message.NewBeginTxnMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.BeginTxnMessageHeader{
			KeepaliveMilliseconds: keepalive.Milliseconds(),
		}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().
		WithTimeTick(timetick).
		WithLastConfirmed(rmq.NewRmqID(1)).
		WithLastConfirmedUseMessageID().
		WithTxnContext(message.TxnContext{
			TxnID:     message.TxnID(txnID),
			Keepalive: keepalive,
		}).
		IntoImmutableMessage(rmq.NewRmqID(1))
	return message.MustAsImmutableBeginTxnMessageV2(msg)
}

func TestMixedDeltaCommitAdmission(t *testing.T) {
	for _, tc := range []struct {
		name       string
		bodies     []message.MessageType
		reject     bool
		deleteRows uint64
	}{
		{"upsert_with_delete", []message.MessageType{message.MessageTypeUpsert, message.MessageTypeUpdate}, true, 1},
		{"update_upsert_with_delete", []message.MessageType{message.MessageTypeUpdate, message.MessageTypeUpsert}, true, 1},
		{"upsert_insert_only", []message.MessageType{message.MessageTypeUpsert, message.MessageTypeUpdate}, false, 0},
		{"delete_update", []message.MessageType{message.MessageTypeDelete, message.MessageTypeUpdate}, true, 0},
		{"update_delete", []message.MessageType{message.MessageTypeUpdate, message.MessageTypeDelete}, true, 0},
		{"insert_delete_update", []message.MessageType{message.MessageTypeInsert, message.MessageTypeDelete, message.MessageTypeUpdate}, true, 0},
		{"update_only", []message.MessageType{message.MessageTypeUpdate, message.MessageTypeUpdate}, false, 0},
		{"delete_only", []message.MessageType{message.MessageTypeDelete, message.MessageTypeDelete}, false, 0},
		{"partial_upsert", []message.MessageType{message.MessageTypeDelete, message.MessageTypeInsert}, false, 0},
		{"insert_update", []message.MessageType{message.MessageTypeInsert, message.MessageTypeUpdate}, false, 0},
	} {
		for _, legacy := range []bool{false, true} {
			t.Run(tc.name+"/legacy="+strconv.FormatBool(legacy), func(t *testing.T) {
				metrics := metricsutil.NewTxnMetrics(t.Name())
				defer metrics.Close()
				s := newTxnSession("v1", message.TxnContext{TxnID: 1, Keepalive: message.TxnKeepaliveInfinite}, 1, metrics.BeginTxn())
				defer s.Cleanup()
				cleaned := 0
				s.RegisterCleanup(func() { cleaned++ }, 1)
				for i, typ := range tc.bodies {
					tt := uint64(i + 2)
					require.NoError(t, s.AddNewMessage(t.Context(), tt))
					s.AddNewMessageDoneAndKeepalive(newTxnBodyMessage(tt, typ, tc.deleteRows))
				}
				require.NoError(t, s.AddNewMessage(t.Context(), 5))
				s.AddNewMessageFail()
				count := uint64(len(tc.bodies))
				if legacy {
					count = 0
				}
				err := s.RequestCommitAndWait(t.Context(), 6, count)
				if tc.reject {
					require.ErrorContains(t, err, "both DELETE and UPDATE")
					require.True(t, status.AsStreamingError(err).IsInvalidArgument())
					require.True(t, status.AsStreamingError(err).IsUnrecoverable())
					require.False(t, status.AsStreamingError(err).IsTxnExpired())
					require.Equal(t, message.TxnStateRollbacked, s.State())
					require.True(t, s.IsExpiredOrDone(6))
					require.True(t, status.AsStreamingError(s.AddNewMessage(t.Context(), 7)).IsTxnExpired())
					require.True(t, status.AsStreamingError(s.RequestCommitAndWait(t.Context(), 7, count)).IsTxnExpired())
				} else {
					require.NoError(t, err)
					require.Zero(t, cleaned)
					s.CommitDone()
				}
				s.Cleanup()
				require.Equal(t, 1, cleaned)
			})
		}
	}
}

func TestMixedDeltaCommitWaitsForBodyCompletion(t *testing.T) {
	for _, failed := range []bool{false, true} {
		t.Run(strconv.FormatBool(failed), func(t *testing.T) {
			metrics := metricsutil.NewTxnMetrics(t.Name())
			defer metrics.Close()
			s := newTxnSession("v1", message.TxnContext{TxnID: 1, Keepalive: message.TxnKeepaliveInfinite}, 1, metrics.BeginTxn())
			defer s.Cleanup()
			require.NoError(t, s.AddNewMessage(t.Context(), 2))
			s.AddNewMessageDoneAndKeepalive(newTxnBodyMessage(2, message.MessageTypeDelete, 0))
			require.NoError(t, s.AddNewMessage(t.Context(), 3))
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- s.RequestCommitAndWait(ctx, 4, 0) }()
			require.Eventually(t, func() bool { return s.State() == message.TxnStateOnCommit }, time.Second, time.Millisecond)
			select {
			case err := <-done:
				t.Fatalf("commit finished before body: %v", err)
			default:
			}
			if failed {
				s.AddNewMessageFail()
				require.NoError(t, <-done)
				s.CommitDone()
			} else {
				s.AddNewMessageDoneAndKeepalive(newTxnBodyMessage(3, message.MessageTypeUpdate, 0))
				require.True(t, status.AsStreamingError(<-done).IsInvalidArgument())
			}
		})
	}
}

func TestRecoveredMixedDeltaCommitAdmission(t *testing.T) {
	resource.InitForTest(t)
	for _, tc := range []struct {
		name        string
		first       message.MessageType
		recoverBoth bool
	}{
		{"recovered delete and update", message.MessageTypeDelete, true},
		{"update after recovered upsert", message.MessageTypeUpsert, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			begin := newImmutableBeginTxnMessageWithVChannel("v1", 1, 1, message.TxnKeepaliveInfinite)
			builder := message.NewImmutableTxnMessageBuilder(begin)
			builder.Add(newMutableTxnBody(tc.first, 1).WithTxnContext(*begin.TxnContext()).WithTimeTick(2).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(2)))
			update := newMutableTxnBody(message.MessageTypeUpdate, 0).WithTxnContext(*begin.TxnContext()).WithTimeTick(3).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(3))
			if tc.recoverBoth {
				builder.Add(update)
			}
			m := NewTxnManager(types.PChannelInfo{Name: "mixed-recovery"}, map[message.TxnID]*message.ImmutableTxnMessageBuilder{1: builder})
			defer m.Close()
			session, err := m.GetSessionOfTxn(1)
			require.NoError(t, err)
			if !tc.recoverBoth {
				require.NoError(t, session.AddNewMessage(t.Context(), 3))
				session.AddNewMessageDoneAndKeepalive(update)
			}
			err = session.RequestCommitAndWait(t.Context(), 4, 2)
			require.True(t, status.AsStreamingError(err).IsInvalidArgument())
			m.CleanupTxnUntil(5)
			_, err = m.GetSessionOfTxn(1)
			require.True(t, status.AsStreamingError(err).IsTxnExpired())
			select {
			case <-m.RecoverDone():
			default:
				t.Fatal("rejected recovered transaction must release recovery barrier")
			}
		})
	}
}

func TestManagerRecoversUpsertEffects(t *testing.T) {
	resource.InitForTest(t)
	for _, effects := range []bool{false, true} {
		ctx := message.TxnContext{TxnID: 70, Keepalive: message.TxnKeepaliveInfinite}
		begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("p_1v0").WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable().WithTxnContext(ctx).WithTimeTick(10).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(10))
		header := &message.UpsertMessageHeader{CollectionId: 1}
		if effects {
			header.DeleteRows = 1
		}
		body := message.NewUpsertMessageBuilderV2().WithVChannel("p_1v0").WithHeader(header).WithBody(&message.UpsertMessageBody{}).MustBuildMutable().WithTxnContext(ctx).WithTimeTick(11).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(11))
		insert := message.NewInsertMessageBuilderV1().WithVChannel("p_1v0").WithHeader(&message.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{}).MustBuildMutable().WithTxnContext(ctx).WithTimeTick(12).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(12))
		manager := NewTxnManager(types.PChannelInfo{Name: "test"}, map[message.TxnID]*message.ImmutableTxnMessageBuilder{70: message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin)).Add(body).Add(insert)})
		session, err := manager.GetSessionOfTxn(70)
		require.NoError(t, err)
		require.Equal(t, !effects, session.IsInsertOnly())
		require.NoError(t, session.RequestCommitAndWait(t.Context(), 13, 2))
		session.CommitDone()
		manager.Close()
	}
}

func TestManagerCloseCleansSessionsAndPreservesUncertainCommit(t *testing.T) {
	metrics := metricsutil.NewTxnMetrics("manager-close")
	defer metrics.Close()
	s := newTxnSession("p_1v0", message.TxnContext{TxnID: 1, Keepalive: time.Second}, 0, metrics.BeginTxn())
	require.NoError(t, s.AddNewMessage(context.Background(), 0))
	s.AddNewMessageDoneAndKeepalive(newTxnBodyMessage(0, message.MessageTypeInsert, 0))
	require.NoError(t, s.RequestCommitAndWait(context.Background(), 0, 1))
	cleaned := false
	s.RegisterCleanup(func() { cleaned = true }, 0)
	m := &TxnManager{sessions: map[message.TxnID]*TxnSession{1: s}, recoveredSessions: map[message.TxnID]struct{}{1: {}}, recoveredSessionsDoneChan: make(chan struct{})}
	m.Close()
	require.Equal(t, message.TxnStateOnCommit, s.State(), "WAL recovery owns the ambiguous outcome")
	require.True(t, cleaned)
	require.Empty(t, m.sessions)
	require.Empty(t, m.recoveredSessions)
	select {
	case <-m.RecoverDone():
	default:
		t.Fatal("close must release recovery waiters")
	}
	m.Close()
}

func newTxnBodyMessage(timetick uint64, typ message.MessageType, deleteRows uint64) message.ImmutableMessage {
	return newMutableTxnBody(typ, deleteRows).WithTimeTick(timetick).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(1))
}

func newMutableTxnBody(typ message.MessageType, deleteRows uint64) message.MutableMessage {
	var body message.MutableMessage
	switch typ {
	case message.MessageTypeInsert:
		body = message.CreateTestEmptyInsertMesage(1, nil)
	case message.MessageTypeDelete:
		body = message.NewDeleteMessageBuilderV1().WithVChannel("v1").WithHeader(&message.DeleteMessageHeader{}).WithBody(&msgpb.DeleteRequest{}).MustBuildMutable()
	case message.MessageTypeUpdate:
		body = message.NewUpdateMessageBuilderV2().WithVChannel("v1").WithHeader(&message.UpdateMessageHeader{}).WithBody(&message.UpdateMessageBody{}).MustBuildMutable()
	case message.MessageTypeUpsert:
		body = message.NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(&message.UpsertMessageHeader{DeleteRows: deleteRows}).WithBody(&message.UpsertMessageBody{}).MustBuildMutable()
	default:
		panic("unsupported transaction test body type")
	}
	return body
}
