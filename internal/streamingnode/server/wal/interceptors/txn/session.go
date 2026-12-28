package txn

import (
	"context"
	"math"
	"sync"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type txnSessionKeyType int

var txnSessionKeyValue txnSessionKeyType = 1

// newTxnSession creates a new transaction session.
func newTxnSession(
	vchannel string,
	txnContext message.TxnContext,
	timetick uint64,
	metricsGuard *metricsutil.TxnMetricsGuard,
) *TxnSession {
	return &TxnSession{
		mu:            sync.Mutex{},
		vchannel:      vchannel,
		lastTimetick:  timetick,
		txnContext:    txnContext,
		inFlightCount: 0,
		state:         message.TxnStateInFlight,
		doneWait:      nil,
		metricsGuard:  metricsGuard,
	}
}

// TxnSession is a session for a transaction.
type TxnSession struct {
	mu                     sync.Mutex
	vchannel               string                       // The vchannel of the session.
	lastTimetick           uint64                       // session last timetick.
	expired                bool                         // The flag indicates the transaction has trigger expired once.
	txnContext             message.TxnContext           // transaction id of the session
	inFlightCount          int                          // The message is in flight count of the session.
	bodyCount              uint64                       // Successfully appended logical bodies, excluding backend retries.
	state                  message.TxnState             // The state of the session.
	doneWait               chan struct{}                // The channel for waiting the transaction committed.
	definitelyNotCommitted bool                         // The rollback is known not to have committed; fencing an unresolved Commit does not establish this.
	cleanupCallbacks       []func()                     // The cleanup callbacks function for the session.
	hasNonInsert           bool                         // A successful body requires Transform consumption.
	hasDelete              bool                         // A successful body has DELETE effects.
	hasUpdate              bool                         // Successfully appended UPDATE body.
	metricsGuard           *metricsutil.TxnMetricsGuard // The metrics guard for the session.
}

// VChannel returns the vchannel of the session.
func (s *TxnSession) VChannel() string {
	return s.vchannel
}

// TxnContext returns the txn context of the session.
func (s *TxnSession) TxnContext() message.TxnContext {
	return s.txnContext
}

// AddNewMessage adds a new message to the session.
func (s *TxnSession) AddNewMessage(ctx context.Context, timetick uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.state == message.TxnStateRollbacked && s.definitelyNotCommitted {
		return status.NewTransactionExpired("txn %d rolled back before commit", s.txnContext.TxnID)
	}
	if s.state != message.TxnStateInFlight {
		return status.NewInvalidTransactionState("AddNewMessage", message.TxnStateInFlight, s.state)
	}
	if err := s.checkIfExpired(timetick); err != nil {
		return err
	}
	s.inFlightCount++
	return nil
}

// AddNewMessageDoneAndKeepalive records successful body effects, renews the lease,
// and completes admission before notifying a waiting Commit.
func (s *TxnSession) AddNewMessageDoneAndKeepalive(msg message.ImmutableMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch msg.MessageType() {
	case message.MessageTypeInsert:
	case message.MessageTypeUpsert:
		if message.MustAsImmutableUpsertMessageV2(msg).Header().GetDeleteRows() > 0 {
			s.hasNonInsert = true
			s.hasDelete = true
		}
	case message.MessageTypeDelete:
		s.hasNonInsert = true
		s.hasDelete = true
	case message.MessageTypeUpdate:
		s.hasNonInsert = true
		s.hasUpdate = true
	default:
		s.hasNonInsert = true
	}

	timetick := msg.TimeTick()
	// make a refresh lease here.
	if s.lastTimetick < timetick {
		s.lastTimetick = timetick
	}
	s.bodyCount++
	s.inFlightCount--
	if s.doneWait != nil && s.inFlightCount == 0 {
		close(s.doneWait)
	}
}

// IsInsertOnly is stable after RequestCommitAndWait succeeds. Record successful
// body effects before releasing their in-flight slots, including recovered bodies.
func (s *TxnSession) IsInsertOnly() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bodyCount > 0 && !s.hasNonInsert
}

// AddNewMessageFail decreases the in flight count of the session but not refresh the lease.
func (s *TxnSession) AddNewMessageFail() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.inFlightCount--
	if s.doneWait != nil && s.inFlightCount == 0 {
		close(s.doneWait)
	}
}

// isExpiredOrDone checks if the session is expired or done.
func (s *TxnSession) IsExpiredOrDone(ts uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.isExpiredOrDone(ts)
}

// State returns the state of the session.
func (s *TxnSession) State() message.TxnState {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.state
}

// isExpiredOrDone checks if the session is expired or done.
func (s *TxnSession) isExpiredOrDone(ts uint64) bool {
	// Expiration rejects new requests immediately, but accepted bodies still
	// need to register cleanup and finish using their segment/write-set refs.
	// They also retain the transaction's LCMID pin until completion.
	if s.inFlightCount != 0 {
		return false
	}
	return s.expired || s.expiredTimeTick() <= ts || s.state == message.TxnStateRollbacked || s.state == message.TxnStateCommitted
}

// expiredTimeTick returns the expired time tick of the session.
func (s *TxnSession) expiredTimeTick() uint64 {
	if s.txnContext.Keepalive == message.TxnKeepaliveInfinite {
		return math.MaxUint64
	}
	return tsoutil.AddPhysicalDurationOnTs(s.lastTimetick, s.txnContext.Keepalive)
}

// RequestCommitAndWait request commits the transaction and waits for the all messages sent.
func (s *TxnSession) RequestCommitAndWait(ctx context.Context, timetick uint64, bodyCnt uint64) error {
	waitCh, err := s.getDoneChan(timetick, message.TxnStateOnCommit)
	if err != nil {
		return err
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-waitCh:
		s.mu.Lock()
		defer s.mu.Unlock()
		if bodyCnt != 0 && bodyCnt != s.bodyCount {
			// No Commit has reached WAL. End this attempt and release references;
			// the producer retries the entire transaction with a fresh TxnID.
			s.state = message.TxnStateRollbacked
			s.definitelyNotCommitted = true
			s.cleanup()
			return status.NewTransactionExpired("txn %d body count mismatch: expected %d, appended %d", s.txnContext.TxnID, bodyCnt, s.bodyCount)
		}
		// Classify only after all admitted appends finish: an in-flight body
		// may still succeed, and a failed append does not make a transaction nonempty.
		if s.bodyCount == 0 {
			s.state = message.TxnStateRollbacked
			s.cleanup()
			return status.NewInvalidArgument("cannot commit an empty transaction")
		}
		// TransformLogEntry represents either DELETE or UPDATE for one commit.
		// Reject their mixture before CommitTxn reaches WAL, including CDC replay.
		if s.hasDelete && s.hasUpdate {
			s.state = message.TxnStateRollbacked
			s.definitelyNotCommitted = true
			s.cleanup()
			return status.NewInvalidArgument("cannot commit a transaction containing both DELETE and UPDATE")
		}
		return nil
	}
}

// CommitDone marks the transaction as committed.
func (s *TxnSession) CommitDone() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.state != message.TxnStateOnCommit {
		// unreachable code here.
		panic("invalid state for commit done")
	}
	s.state = message.TxnStateCommitted
	s.cleanup()
}

// RejectCommit marks the transaction as rollbacked after commit admission rejects it.
func (s *TxnSession) RejectCommit() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.state != message.TxnStateOnCommit {
		// unreachable code here.
		panic("invalid state for commit rejection")
	}
	s.state = message.TxnStateRollbacked
	s.definitelyNotCommitted = true
	s.cleanup()
}

// RequestRollback rolls back the transaction.
func (s *TxnSession) RequestRollback(ctx context.Context, timetick uint64) error {
	waitCh, err := s.getDoneChan(timetick, message.TxnStateOnRollback)
	if err != nil {
		return err
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-waitCh:
		return nil
	}
}

// RollbackDone marks the transaction as rollbacked.
func (s *TxnSession) RollbackDone() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.state != message.TxnStateOnRollback {
		// unreachable code here.
		panic("invalid state for rollback done")
	}
	s.state = message.TxnStateRollbacked
	s.definitelyNotCommitted = true
	s.cleanup()
}

// RegisterCleanup registers the cleanup function for the session.
// It will be called when the session is expired or done.
// !!! A committed/rollbacked or expired session will never be seen by other components.
// so the cleanup function will always be called.
func (s *TxnSession) RegisterCleanup(f func(), ts uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.isExpiredOrDone(ts) {
		panic("unreachable code: register cleanup for expired or done session")
	}
	s.cleanupCallbacks = append(s.cleanupCallbacks, f)
}

// Cleanup cleans up the session.
func (s *TxnSession) Cleanup() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.cleanup()
}

// abort terminates a session under the exclusive WAL lock. Marking the outcome
// lets LastConfirmedMessageID advance without waiting for the session's lease.
func (s *TxnSession) abort() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Never infer a failed Commit from an unresolved admitted state.
	retryable := s.state == message.TxnStateInFlight || s.state == message.TxnStateOnRollback || s.state == message.TxnStateRollbacked
	if s.state != message.TxnStateCommitted {
		s.state = message.TxnStateRollbacked
		s.definitelyNotCommitted = retryable
	}
	s.cleanup()
	return retryable
}

// cleanupIfExpiredOrDone atomically retires a session and captures whether it
// definitely did not commit. A caller may already hold this session pointer;
// marking expiration under the same mutex as commit admission prevents that
// caller from committing after we publish a retryable terminal result.
func (s *TxnSession) cleanupIfExpiredOrDone(ts uint64) (cleaned, retryable bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.isExpiredOrDone(ts) {
		return false, false
	}
	if s.state == message.TxnStateInFlight {
		s.expired = true
	}
	retryable = s.state == message.TxnStateInFlight || s.state == message.TxnStateOnRollback || s.state == message.TxnStateRollbacked
	s.cleanup()
	return true, retryable
}

// cleanup calls the cleanup functions.
func (s *TxnSession) cleanup() {
	for _, f := range s.cleanupCallbacks {
		f()
	}
	s.metricsGuard.Done(s.state)
	s.metricsGuard = nil
	s.cleanupCallbacks = nil
}

// getDoneChan returns the channel for waiting the transaction committed.
func (s *TxnSession) getDoneChan(timetick uint64, state message.TxnState) (<-chan struct{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.state == message.TxnStateRollbacked && s.definitelyNotCommitted {
		return nil, status.NewTransactionExpired("txn %d rolled back before commit", s.txnContext.TxnID)
	}
	// An admitted/committed transaction must never become a retryable expiry
	// merely because its lease elapsed. Resolve its state before checking TTL.
	if s.state != message.TxnStateInFlight {
		return nil, status.NewInvalidTransactionState("GetWaitChan", message.TxnStateInFlight, s.state)
	}
	if err := s.checkIfExpired(timetick); err != nil {
		return nil, err
	}
	s.state = state

	if s.doneWait == nil {
		s.doneWait = make(chan struct{})
		if s.inFlightCount == 0 {
			close(s.doneWait)
		}
	}
	return s.doneWait, nil
}

// checkIfExpired checks if the session is expired.
func (s *TxnSession) checkIfExpired(tt uint64) error {
	if s.expired {
		return status.NewTransactionExpired("some message of txn %d has been expired, expired at %d, current %d", s.txnContext.TxnID, s.expiredTimeTick(), tt)
	}
	expiredTimeTick := s.expiredTimeTick()
	if tt >= expiredTimeTick {
		// once the session is expired, it will never be active again.
		s.expired = true
		return status.NewTransactionExpired("txn %d expired at %d, current %d", s.txnContext.TxnID, expiredTimeTick, tt)
	}
	return nil
}

// WithTxnSession returns a new context with the TxnSession.
func WithTxnSession(ctx context.Context, session *TxnSession) context.Context {
	return context.WithValue(ctx, txnSessionKeyValue, session)
}

// GetTxnSessionFromContext returns the TxnSession from the context.
func GetTxnSessionFromContext(ctx context.Context) *TxnSession {
	if ctx == nil {
		return nil
	}
	if v := ctx.Value(txnSessionKeyValue); v != nil {
		if session, ok := v.(*TxnSession); ok {
			return session
		}
	}
	return nil
}
