package timetick

import (
	"context"
	"time"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/ack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const interceptorName = "timetick"

var (
	_ interceptors.InterceptorWithMetrics       = (*timeTickAppendInterceptor)(nil)
	_ interceptors.InterceptorWithGracefulClose = (*timeTickAppendInterceptor)(nil)
)

// timeTickAppendInterceptor is a append interceptor.
type timeTickAppendInterceptor struct {
	operator    *timeTickSyncOperator
	txnManager  *txn.TxnManager
	commitLocks *lock.KeyLock[message.TxnID]
	tombstones  *utility.TxnTombstones
}

func (impl *timeTickAppendInterceptor) Name() string {
	return interceptorName
}

// Do implements AppendInterceptor.
func (impl *timeTickAppendInterceptor) DoAppend(ctx context.Context, msg message.MutableMessage, append interceptors.Append) (msgID message.MessageID, err error) {
	if msg.MessageType() != message.MessageTypeCommitTxn || msg.ReplicateHeader() != nil {
		return impl.doAppend(ctx, msg, append)
	}
	id := msg.TxnContext().TxnID
	// Serialize duplicate native commits through result publication, including
	// the gap between session completion and TimeTick cleanup. Different txns
	// remain concurrent; CDC is serialized by its existing replicate manager.
	impl.commitLocks.Lock(id)
	defer impl.commitLocks.Unlock(id)
	if result := impl.tombstones.Get(id, msg.VChannel()); result != nil {
		*utility.GetExtraAppendResult(ctx) = result.Result
		return result.MessageID, nil
	}
	msgID, err = impl.doAppend(ctx, msg, append)
	if err == nil {
		impl.tombstones.Add(&utility.TxnTombstone{
			VChannel: msg.VChannel(), MessageID: msgID,
			Result: *utility.GetExtraAppendResult(ctx),
		})
	}
	return msgID, err
}

func (impl *timeTickAppendInterceptor) validateTxnSplitState(msg message.MutableMessage) error {
	switch msg.MessageType() {
	case message.MessageTypeBeginTxn, message.MessageTypeCommitTxn:
	default:
		return nil
	}
	if funcutil.IsControlChannel(msg.VChannel()) {
		return nil
	}
	if impl.operator == nil || impl.operator.interceptorBuildParam == nil || impl.operator.interceptorBuildParam.ShardManager == nil {
		return nil
	}
	effective := impl.operator.interceptorBuildParam.ShardManager.SplitState(msg.VChannel()).EffectiveState()
	if effective != streamingpb.VChannelState_VCHANNEL_STATE_NORMAL &&
		effective != streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING {
		return status.NewShardFenced("shard %s is %s", msg.VChannel(), effective)
	}
	return nil
}

func (impl *timeTickAppendInterceptor) doAppend(ctx context.Context, msg message.MutableMessage, append interceptors.Append) (msgID message.MessageID, err error) {
	if err := impl.validateTxnSplitState(msg); err != nil {
		return nil, err
	}
	finalMsg := msg
	cm := impl.operator.MVCCManager()
	defer func() {
		if err == nil {
			// the cursor manager should beready since the timetick interceptor is ready.
			cm.UpdateMVCC(finalMsg)
		}
	}()

	if msg.MessageType() == message.MessageTypeAlterWAL {
		return impl.appendAlterWAL(ctx, msg, append)
	}

	ackManager := impl.operator.AckManager()
	var txnSession *txn.TxnSession
	var immutableMsg message.ImmutableMessage
	if msg.MessageType() != message.MessageTypeTimeTick && msg.MessageType() != message.MessageTypeMVCCBarrier {
		// Allocate new timestamp acker for message.
		var acker *ack.Acker
		acker, err = ackManager.AllocateForAppend(ctx, msg.BarrierTimeTick())
		if err != nil {
			return nil, merr.Wrap(err, "allocate timestamp failed")
		}

		// Assign timestamp to message and call the append method.
		msg = msg.
			WithTimeTick(acker.Timestamp()).                  // message assigned with these timetick.
			WithLastConfirmed(acker.LastConfirmedMessageID()) // start consuming from these message id, the message which timetick greater than current timetick will never be lost.

		defer func() {
			if err != nil {
				acker.Ack(ack.OptError(err))
				return
			}
			acker.Ack(
				ack.OptImmutableMessage(immutableMsg),
				ack.OptTxnSession(txnSession),
			)
		}()
	}

	switch msg.MessageType() {
	case message.MessageTypeBeginTxn:
		if txnSession, msg, err = impl.handleBegin(ctx, msg); err != nil {
			return nil, err
		}
	case message.MessageTypeCommitTxn:
		if txnSession, err = impl.handleCommit(ctx, msg); err != nil {
			return nil, err
		}
		defer func() {
			if txn.IsCommitAdmissionRejected(err) {
				txnSession.RejectCommit()
			} else if err == nil {
				txnSession.CommitDone()
			}
			// Cancellation/fencing ends this writer. For either transaction origin,
			// WAL recovery determines the outcome; a failed append is not a Commit.
		}()
	case message.MessageTypeRollbackTxn:
		if txnSession, err = impl.handleRollback(ctx, msg); err != nil {
			return nil, err
		}
		defer txnSession.RollbackDone()
	case message.MessageTypeTimeTick, message.MessageTypeMVCCBarrier:
		// cleanup the expired transaction sessions and the already done transaction.
		impl.txnManager.CleanupTxnUntil(msg.TimeTick())
		impl.tombstones.Advance(msg.TimeTick())
	default:
		// handle the transaction body message.
		if msg.TxnContext() != nil {
			if txnSession, err = impl.handleTxnMessage(ctx, msg); err != nil {
				return nil, err
			}
			defer func() {
				if err != nil {
					txnSession.AddNewMessageFail()
					return
				}
				// Complete successful body effects before the deferred ACK.
				txnSession.AddNewMessageDoneAndKeepalive(immutableMsg)
			}()
		}
	}

	// Attach the txn session to the context.
	// So the all interceptors of append operation can see it.
	if txnSession != nil {
		ctx = txn.WithTxnSession(ctx, txnSession)
	}
	if finalMsg, immutableMsg, err = impl.appendMsg(ctx, msg, append); err != nil {
		return nil, err
	}
	return immutableMsg.MessageID(), nil
}

// GracefulClose implements InterceptorWithGracefulClose.
func (impl *timeTickAppendInterceptor) GracefulClose() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	logger := mlog.With(mlog.Any("pchannel", impl.operator.interceptorBuildParam.ChannelInfo))
	logger.Info(context.TODO(), "timeTickAppendInterceptor is closing, try to perform a txn manager graceful shutdown")
	if err := impl.txnManager.GracefulClose(ctx); err != nil {
		logger.Warn(context.TODO(), "timeTickAppendInterceptor is closed", mlog.Err(err))
		return
	}
	logger.Info(context.TODO(), "txnManager of timeTickAppendInterceptor is graceful closed")
}

// Close implements AppendInterceptor.
func (impl *timeTickAppendInterceptor) Close() {
	resource.Resource().TimeTickInspector().UnregisterSyncOperator(impl.operator)
	impl.operator.Close()
	impl.txnManager.Close()
}

// handleBegin handle the begin transaction message.
func (impl *timeTickAppendInterceptor) handleBegin(ctx context.Context, msg message.MutableMessage) (*txn.TxnSession, message.MutableMessage, error) {
	beginTxnMsg, err := message.AsMutableBeginTxnMessageV2(msg)
	if err != nil {
		return nil, nil, err
	}
	// Begin transaction will generate a txn context.
	session, err := impl.txnManager.BeginNewTxn(ctx, beginTxnMsg)
	if err != nil {
		return nil, nil, err
	}
	return session, msg.WithTxnContext(session.TxnContext()), nil
}

// handleCommit handle the commit transaction message.
func (impl *timeTickAppendInterceptor) handleCommit(ctx context.Context, msg message.MutableMessage) (*txn.TxnSession, error) {
	commitTxnMsg, err := message.AsMutableCommitTxnMessageV2(msg)
	if err != nil {
		return nil, err
	}
	session, err := impl.txnManager.GetSessionOfTxn(commitTxnMsg.TxnContext().TxnID)
	if err != nil {
		return nil, err
	}

	// Start commit the message.
	if err = session.RequestCommitAndWait(ctx, msg.TimeTick(), commitTxnMsg.Header().BodyCnt); err != nil {
		return nil, err
	}
	return session, nil
}

// handleRollback handle the rollback transaction message.
func (impl *timeTickAppendInterceptor) handleRollback(ctx context.Context, msg message.MutableMessage) (session *txn.TxnSession, err error) {
	rollbackTxnMsg, err := message.AsMutableRollbackTxnMessageV2(msg)
	if err != nil {
		return nil, err
	}
	session, err = impl.txnManager.GetSessionOfTxn(rollbackTxnMsg.TxnContext().TxnID)
	if err != nil {
		return nil, err
	}

	// Start commit the message.
	if err = session.RequestRollback(ctx, msg.TimeTick()); err != nil {
		return nil, err
	}
	return session, nil
}

// handleTxnMessage handle the transaction body message.
func (impl *timeTickAppendInterceptor) handleTxnMessage(ctx context.Context, msg message.MutableMessage) (session *txn.TxnSession, err error) {
	txnContext := msg.TxnContext()
	session, err = impl.txnManager.GetSessionOfTxn(txnContext.TxnID)
	if err != nil {
		return nil, err
	}
	// Add the message to the transaction.
	if err = session.AddNewMessage(ctx, msg.TimeTick()); err != nil {
		return nil, err
	}
	return session, nil
}

// appendMsg is a helper function to append message.
func (impl *timeTickAppendInterceptor) appendMsg(
	ctx context.Context,
	msg message.MutableMessage,
	append func(context.Context, message.MutableMessage) (message.MessageID, error),
) (message.MutableMessage, message.ImmutableMessage, error) {
	msgID, err := append(ctx, msg)
	rewritten := utility.TakeAppendResultMessage(ctx)
	if err != nil {
		return msg, nil, err
	}
	if rewritten != nil {
		msg = rewritten
		if m := utility.GetAppendMetrics(ctx); m != nil {
			m.SetMessage(rewritten)
		}
	}
	immutableMsg := msg.IntoImmutableMessage(msgID)
	utility.ReplaceAppendResultTimeTick(ctx, immutableMsg.TimeTick())
	utility.ReplaceAppendResultLastConfirmedMessageID(ctx, immutableMsg.LastConfirmedMessageID())
	utility.ReplaceAppendResultTxnContext(ctx, immutableMsg.TxnContext())
	return msg, immutableMsg, nil
}
