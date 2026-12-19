package utility

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

// NewTxnBuffer creates a new txn buffer.
func NewTxnBuffer(logger *mlog.Logger, metrics *metricsutil.ScannerMetrics) *TxnBuffer {
	return &TxnBuffer{
		logger:   logger,
		builders: make(map[message.TxnID]*message.ImmutableTxnMessageBuilder),
		metrics:  metrics,
	}
}

// NewRecoveryTxnBuffer also retains definite failures for physical recovery and replica promotion.
func NewRecoveryTxnBuffer(logger *mlog.Logger, metrics *metricsutil.ScannerMetrics, expired *ExpiredTxns) *TxnBuffer {
	if expired == nil {
		expired = NewExpiredTxns()
	}
	b := NewTxnBuffer(logger, metrics)
	b.expired = expired
	return b
}

// TxnBuffer is a buffer for txn messages.
type TxnBuffer struct {
	logger   *mlog.Logger
	builders map[message.TxnID]*message.ImmutableTxnMessageBuilder
	metrics  *metricsutil.ScannerMetrics
	expired  *ExpiredTxns
	bytes    int
}

// ExpiredTxns returns the recovery scanner's bounded failure history.
func (b *TxnBuffer) ExpiredTxns() *ExpiredTxns {
	return b.expired
}

// DisableExpiredTxns releases startup-only history before the scanner resumes live tailing.
func (b *TxnBuffer) DisableExpiredTxns() {
	b.expired = nil
}

func (b *TxnBuffer) Bytes() int {
	return b.bytes
}

// GetUncommittedMessageBuilder returns the uncommitted message builders.
func (b *TxnBuffer) GetUncommittedMessageBuilder() map[message.TxnID]*message.ImmutableTxnMessageBuilder {
	return b.builders
}

// Snapshot copies the unfinished transaction builders at an observation boundary.
// The caller must own the buffer exclusively while taking the snapshot. Messages
// are immutable, but builders and their body slices must not be shared: Build
// consumes the builder and replaces the body entries when a transaction commits.
func (b *TxnBuffer) Snapshot() *TxnBuffer {
	snapshot := NewTxnBuffer(b.logger, b.metrics)
	snapshot.bytes = b.bytes
	snapshot.expired = b.expired.Clone()
	for id, builder := range b.builders {
		begin, body := builder.Messages()
		copy := message.NewImmutableTxnMessageBuilder(begin)
		for _, msg := range body {
			copy.Add(msg)
		}
		snapshot.builders[id] = copy
	}
	return snapshot
}

// HandleImmutableMessages handles immutable messages.
// The timetick of msgs should be in ascending order, and the timetick of all messages is less than or equal to ts.
// Hold the uncommitted txn messages until the commit or rollback message comes and pop the committed txn messages.
func (b *TxnBuffer) HandleImmutableMessages(msgs []message.ImmutableMessage, ts uint64) []message.ImmutableMessage {
	result := make([]message.ImmutableMessage, 0, len(msgs))
	for _, msg := range msgs {
		// Every durable exclusive operation ends transactions in its WAL lock scope.
		abort := msg.MessageType().IsExclusiveRequired()
		if msg.MessageType() == message.MessageTypeAlterReplicateConfig {
			abort = !message.MustAsImmutableAlterReplicateConfigMessageV2(msg).Header().Ignore
		}
		if abort {
			for id, builder := range b.builders {
				begin, _ := builder.Messages()
				if msg.MessageType() == message.MessageTypeFlushAll || msg.IsPChannelLevel() || msg.VChannel() == "" ||
					msg.MessageType() == message.MessageTypeAlterReplicateConfig ||
					(!funcutil.IsControlChannel(msg.VChannel()) && begin.VChannel() == msg.VChannel()) {
					b.rollbackTxn(id, msg)
				}
			}
		}

		// Not a txn message, can be consumed right now.
		if msg.TxnContext() == nil {
			b.metrics.ObserveAutoCommitTxn()
			result = append(result, msg)
			continue
		}
		switch msg.MessageType() {
		case message.MessageTypeBeginTxn:
			b.handleBeginTxn(msg)
		case message.MessageTypeCommitTxn:
			if newTxnMsg := b.handleCommitTxn(msg); newTxnMsg != nil {
				result = append(result, newTxnMsg)
			}
		case message.MessageTypeRollbackTxn:
			b.handleRollbackTxn(msg)
		default:
			b.handleTxnBodyMessage(msg)
		}
	}
	b.clearExpiredTxn(ts)
	return result
}

// handleBeginTxn handles begin txn message.
func (b *TxnBuffer) handleBeginTxn(msg message.ImmutableMessage) {
	beginMsg, err := message.AsImmutableBeginTxnMessageV2(msg)
	if err != nil {
		b.logger.DPanic(context.TODO(), "failed to convert message to begin txn message, it's a critical error",
			mlog.Int64("txnID", int64(beginMsg.TxnContext().TxnID)),
			mlog.Any("messageID", beginMsg.MessageID()),
			mlog.Err(err))
		return
	}
	if _, ok := b.builders[beginMsg.TxnContext().TxnID]; ok {
		// Because the wal on secondary node may replicate the same txn message, so we need to reset the txn from buffer to avoid
		// the txn body repeated.
		b.logger.Warn(context.TODO(), "txn id already exist, rollback the txn from buffer",
			mlog.Int64("txnID", int64(beginMsg.TxnContext().TxnID)),
			mlog.Any("messageID", beginMsg.MessageID()),
		)
		b.discardBuilder(beginMsg.TxnContext().TxnID)
	}
	b.builders[beginMsg.TxnContext().TxnID] = message.NewImmutableTxnMessageBuilder(beginMsg)
	b.bytes += beginMsg.EstimateSize()
	if b.expired != nil {
		// CDC can replay a new attempt with the same source TxnID.
		b.expired.Remove(beginMsg.TxnContext().TxnID)
	}
}

// handleCommitTxn handles commit txn message.
func (b *TxnBuffer) handleCommitTxn(msg message.ImmutableMessage) message.ImmutableMessage {
	commitMsg, err := message.AsImmutableCommitTxnMessageV2(msg)
	if err != nil {
		b.logger.DPanic(context.TODO(), "failed to convert message to commit txn message, it's a critical error",
			mlog.Int64("txnID", int64(commitMsg.TxnContext().TxnID)),
			mlog.Any("messageID", commitMsg.MessageID()),
			mlog.Err(err))
		return nil
	}
	if b.expired != nil {
		// The durable Commit supersedes failure evidence even if Begin is outside the replay floor.
		b.expired.Remove(commitMsg.TxnContext().TxnID)
	}
	builder, ok := b.builders[commitMsg.TxnContext().TxnID]
	if !ok {
		b.logger.Warn(context.TODO(), "txn id not exist, it may be a repeated committed message, so ignore it",
			mlog.Int64("txnID", int64(commitMsg.TxnContext().TxnID)),
			mlog.Any("messageID", commitMsg.MessageID()),
		)
		return nil
	}

	// build the txn message and remove it from buffer.
	b.bytes -= builder.EstimateSize()
	txnMsg, err := builder.Build(commitMsg)
	delete(b.builders, commitMsg.TxnContext().TxnID)
	if err != nil {
		b.metrics.ObserveErrorTxn()
		b.logger.Warn(context.TODO(), "failed to build txn message, it's a critical error, some data is lost",
			mlog.Int64("txnID", int64(commitMsg.TxnContext().TxnID)),
			mlog.Any("messageID", commitMsg.MessageID()),
			mlog.Err(err))
		return nil
	}
	b.logger.Debug(context.TODO(), "the txn is committed",
		mlog.Int64("txnID", int64(commitMsg.TxnContext().TxnID)),
		mlog.Any("messageID", commitMsg.MessageID()),
	)
	b.metrics.ObserveTxn(message.TxnStateCommitted)
	return txnMsg
}

// handleRollbackTxn handles rollback txn message.
func (b *TxnBuffer) handleRollbackTxn(msg message.ImmutableMessage) {
	rollbackMsg, err := message.AsImmutableRollbackTxnMessageV2(msg)
	if err != nil {
		b.logger.DPanic(context.TODO(), "failed to convert message to rollback txn message, it's a critical error",
			mlog.Int64("txnID", int64(rollbackMsg.TxnContext().TxnID)),
			mlog.Any("messageID", rollbackMsg.MessageID()),
			mlog.Err(err))
		return
	}
	b.logger.Debug(context.TODO(), "the txn is rollback, so drop the txn from buffer",
		mlog.Int64("txnID", int64(rollbackMsg.TxnContext().TxnID)),
		mlog.Any("messageID", rollbackMsg.MessageID()),
	)
	b.rollbackTxn(rollbackMsg.TxnContext().TxnID, msg)
}

func (b *TxnBuffer) rollbackTxn(txnID message.TxnID, msg message.ImmutableMessage) {
	b.discardBuilder(txnID)
	if b.expired != nil {
		b.expired.AddAt(txnID, msg.TimeTick())
	}
}

func (b *TxnBuffer) discardBuilder(txnID message.TxnID) {
	if builder, ok := b.builders[txnID]; ok {
		// just drop the txn from buffer.
		delete(b.builders, txnID)
		b.bytes -= builder.EstimateSize()
		b.metrics.ObserveTxn(message.TxnStateRollbacked)
	}
}

// handleTxnBodyMessage handles txn body message.
func (b *TxnBuffer) handleTxnBodyMessage(msg message.ImmutableMessage) {
	builder, ok := b.builders[msg.TxnContext().TxnID]
	if !ok {
		b.logger.Warn(context.TODO(), "txn id not exist, so ignore the body message",
			mlog.Int64("txnID", int64(msg.TxnContext().TxnID)),
			mlog.Any("messageID", msg.MessageID()),
		)
		return
	}
	builder.Add(msg)
	b.bytes += msg.EstimateSize()
}

// clearExpiredTxn clears the expired txn.
func (b *TxnBuffer) clearExpiredTxn(ts uint64) {
	if b.expired != nil {
		b.expired.Advance(ts)
	}
	for txnID, builder := range b.builders {
		if builder.ExpiredTimeTick() <= ts {
			if b.expired != nil {
				b.expired.AddAt(txnID, ts)
			}
			delete(b.builders, txnID)
			b.bytes -= builder.EstimateSize()
			b.metrics.ObserveExpiredTxn()
			if b.logger.LevelEnabled(mlog.DebugLevel) {
				b.logger.Debug(context.TODO(), "the txn is expired, so drop the txn from buffer",
					mlog.Int64("txnID", int64(txnID)),
					mlog.Uint64("expiredTimeTick", builder.ExpiredTimeTick()),
					mlog.Uint64("currentTimeTick", ts),
				)
			}
		}
	}
}
