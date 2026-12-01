package txn

import (
	"context"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// NewTxnManager creates a new transaction manager.
// incoming buffer is used to recover the uncommitted messages for txn manager.
func NewTxnManager(pchannel types.PChannelInfo, uncommittedTxnBuilders map[message.TxnID]*message.ImmutableTxnMessageBuilder) *TxnManager {
	m := metricsutil.NewTxnMetrics(pchannel.Name)
	sessions := make(map[message.TxnID]*TxnSession, len(uncommittedTxnBuilders))
	recoveredSessions := make(map[message.TxnID]struct{}, len(uncommittedTxnBuilders))
	sessionIDs := make([]int64, 0, len(uncommittedTxnBuilders))
	for _, builder := range uncommittedTxnBuilders {
		beginMessages, body := builder.Messages()
		session := newTxnSession(
			beginMessages.VChannel(),
			*beginMessages.TxnContext(), // must be the txn message.
			beginMessages.TimeTick(),
			m.BeginTxn(),
		)
		for _, msg := range body {
			session.AddNewMessage(context.Background(), msg.TimeTick())
			session.AddNewMessageDoneAndKeepalive(msg)
		}
		sessions[session.TxnContext().TxnID] = session
		recoveredSessions[session.TxnContext().TxnID] = struct{}{}
		sessionIDs = append(sessionIDs, int64(session.TxnContext().TxnID))
	}
	txnManager := &TxnManager{
		mu:                        sync.Mutex{},
		recoveredSessions:         recoveredSessions,
		recoveredSessionsDoneChan: make(chan struct{}),
		sessions:                  sessions,
		closed:                    nil,
		metrics:                   m,
	}
	txnManager.notifyRecoverDone()
	txnManager.SetLogger(resource.Resource().Logger().With(mlog.FieldComponent("txn-manager")))
	txnManager.Logger().Info(context.TODO(), "txn manager recovered with txn", mlog.Int64s("txnIDs", sessionIDs))
	return txnManager
}

// TxnManager is the manager of transactions.
// We don't support cross wal transaction by now and
// We don't support the transaction lives after the wal transferred to another streaming node.
type TxnManager struct {
	mlog.Binder

	mu                        sync.Mutex
	recoveredSessions         map[message.TxnID]struct{}
	recoveredSessionsDoneChan chan struct{}
	sessions                  map[message.TxnID]*TxnSession
	expired                   expiredTxns
	closed                    lifetime.SafeChan
	metrics                   *metricsutil.TxnMetrics
}

// RecoverDone returns a channel that is closed when all transactions are cleaned up.
func (m *TxnManager) RecoverDone() <-chan struct{} {
	return m.recoveredSessionsDoneChan
}

// BeginNewTxn starts a new transaction with a session.
// We only support a transaction work on a streaming node, once the wal is transferred to another node,
// the transaction is treated as expired (rollback), and user will got a expired error, then perform a retry.
func (m *TxnManager) BeginNewTxn(ctx context.Context, msg message.MutableBeginTxnMessageV2) (*TxnSession, error) {
	timetick := msg.TimeTick()
	vchannel := msg.VChannel()

	txnCtx, err := m.buildTxnContext(ctx, msg)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	// The manager is on graceful shutdown.
	// Avoid creating new transactions.
	if m.closed != nil {
		return nil, status.NewTransactionExpired("manager closed")
	}
	session := newTxnSession(vchannel, *txnCtx, timetick, m.metrics.BeginTxn())
	m.expired.advance(timetick)
	// CDC may begin a new receiving attempt with the same source TxnID.
	m.expired.remove(session.TxnContext().TxnID)
	m.sessions[session.TxnContext().TxnID] = session
	return session, nil
}

// buildTxnContext builds the txn context from the message.
func (m *TxnManager) buildTxnContext(ctx context.Context, msg message.MutableBeginTxnMessageV2) (*message.TxnContext, error) {
	if msg.ReplicateHeader() != nil {
		// reuse the txn context if replicated.
		// If the message is replicated, it should never be expired, so we set the keepalive to infinite.
		return &message.TxnContext{
			TxnID:     msg.TxnContext().TxnID,
			Keepalive: message.TxnKeepaliveInfinite,
		}, nil
	}

	keepalive := time.Duration(msg.Header().KeepaliveMilliseconds) * time.Millisecond
	if keepalive == 0 {
		// If keepalive is 0, the txn set the keepalive with default keepalive.
		keepalive = paramtable.Get().StreamingCfg.TxnDefaultKeepaliveTimeout.GetAsDurationByParse()
	}
	if keepalive < 1*time.Millisecond {
		return nil, status.NewInvalidArgument("keepalive must be greater than 1ms")
	}
	id, err := resource.Resource().IDAllocator().Allocate(ctx)
	if err != nil {
		return nil, err
	}
	return &message.TxnContext{
		TxnID:     message.TxnID(id),
		Keepalive: keepalive,
	}, nil
}

// FailTxnAtVChannel aborts all transactions in the specified VChannel.
// An empty VChannel covers the whole PChannel, regardless of transaction origin.
func (m *TxnManager) FailTxnAtVChannel(vchannel string, ts uint64) {
	// avoid the txn to be committed.
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expired.advance(ts)
	ids := make([]int64, 0, len(m.sessions))
	for id, session := range m.sessions {
		if vchannel == "" || session.VChannel() == vchannel {
			if session.abort() {
				m.expired.add(id)
			}
			delete(m.sessions, id)
			delete(m.recoveredSessions, id)
			ids = append(ids, int64(id))
		}
	}
	if len(ids) > 0 {
		m.Logger().Info(context.TODO(), "transaction interrupted", mlog.FieldVChannel(vchannel), mlog.Int64s("txnIDs", ids))
	}
	if len(m.sessions) == 0 && m.closed != nil {
		m.closed.Close()
	}
	m.notifyRecoverDone()
}

// CleanupTxnUntil cleans up the transactions until the specified timestamp.
func (m *TxnManager) CleanupTxnUntil(ts uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expired.advance(ts)

	for id, session := range m.sessions {
		if cleaned, expired := session.cleanupIfExpiredOrDone(ts); cleaned {
			if expired {
				m.expired.add(id)
			}
			delete(m.sessions, id)
			delete(m.recoveredSessions, id)
		}
	}

	// If the manager is on graceful shutdown and all transactions are cleaned up.
	if len(m.sessions) == 0 && m.closed != nil {
		m.closed.Close()
	}

	m.notifyRecoverDone()
}

// notifyRecoverDone notifies the recover done channel if all transactions from recover info is done.
func (m *TxnManager) notifyRecoverDone() {
	if len(m.recoveredSessions) == 0 && m.recoveredSessions != nil {
		close(m.recoveredSessionsDoneChan)
		m.recoveredSessions = nil
	}
}

// GetSessionOfTxn returns the session of the transaction.
func (m *TxnManager) GetSessionOfTxn(id message.TxnID) (*TxnSession, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	session, ok := m.sessions[id]
	if !ok {
		if m.expired.contains(id) {
			return nil, status.NewTransactionExpired("txn %d expired or aborted before commit", id)
		}
		// Cleanup removes committed as well as expired transactions. Absence is
		// not evidence that a Commit failed; its result may also have aged out.
		return nil, status.NewTransactionNotFound(id)
	}
	return session, nil
}

// GracefulClose waits for all transactions to be cleaned up.
func (m *TxnManager) GracefulClose(ctx context.Context) error {
	defer m.metrics.Close()

	m.mu.Lock()
	if m.closed == nil {
		m.closed = lifetime.NewSafeChan()
		if len(m.sessions) == 0 {
			m.closed.Close()
		}
	}
	m.Logger().Info(ctx, "graceful close txn manager", mlog.Int("activeTxnCount", len(m.sessions)))
	m.mu.Unlock()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-m.closed.CloseCh():
		return nil
	}
}

// Close releases session resources after the WAL has stopped and drained append work.
// It preserves unresolved transaction outcomes for durable WAL recovery.
func (m *TxnManager) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, session := range m.sessions {
		session.Cleanup()
		delete(m.sessions, id)
		delete(m.recoveredSessions, id)
	}
	m.notifyRecoverDone()
	if m.closed != nil {
		m.closed.Close()
	}
}

// PendingCompletion returns a notification for an unfinished source transaction.
// The caller holds the source lifecycle lock while checking and releases it
// before waiting, so the transaction can commit or expire normally.
func (m *TxnManager) PendingCompletion(vchannel string) <-chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, session := range m.sessions {
		if session.VChannel() != vchannel {
			continue
		}
		session.mu.Lock()
		if session.hasInsert && session.state != message.TxnStateCommitted && session.state != message.TxnStateRollbacked {
			if session.completion == nil {
				session.completion = make(chan struct{})
			}
			ch := session.completion
			session.mu.Unlock()
			return ch
		}
		session.mu.Unlock()
	}
	return nil
}
