package kafka

import (
	"context"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/confluentinc/confluent-kafka-go/kafka"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const kafkaTransactionAttempts = 3

type transactionalProducer interface {
	BeginTransaction() error
	Produce(*kafka.Message, chan kafka.Event) error
	CommitTransaction(context.Context) error
	AbortTransaction(context.Context) error
	GetFatalError() error
	Close()
}

// kafkaTransactionalWriter serializes one-record transactions. Its producer must
// already be initialized, and its Events channel must be drained by its owner.
// This deliberately does not implement group commit.
type kafkaTransactionalWriter struct {
	producer  transactionalProducer
	gate      chan struct{}
	ctx       context.Context
	cancel    context.CancelCauseFunc
	closeOnce sync.Once
}

func newKafkaTransactionalWriter(p transactionalProducer) *kafkaTransactionalWriter {
	ctx, cancel := context.WithCancelCause(context.Background())
	w := &kafkaTransactionalWriter{
		producer: p,
		gate:     make(chan struct{}, 1),
		ctx:      ctx,
		cancel:   cancel,
	}
	w.gate <- struct{}{}
	return w
}

type kafkaTransactionResult struct {
	id  message.MessageID
	err error
}

func (w *kafkaTransactionalWriter) Append(ctx context.Context, msg *kafka.Message) (message.MessageID, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	case <-w.ctx.Done():
		return nil, context.Cause(w.ctx)
	case <-w.gate:
	}
	if err := context.Cause(w.ctx); err != nil {
		w.gate <- struct{}{}
		return nil, err
	}
	if err := context.Cause(ctx); err != nil {
		w.gate <- struct{}{}
		return nil, err
	}

	result := make(chan kafkaTransactionResult, 1)
	go func() {
		defer func() { w.gate <- struct{}{} }()
		opCtx, cancel := context.WithCancelCause(ctx)
		stop := context.AfterFunc(w.ctx, func() { cancel(context.Cause(w.ctx)) })
		defer stop()
		defer cancel(nil)
		id, err := w.appendRecord(opCtx, msg)
		result <- kafkaTransactionResult{id: id, err: err}
	}()

	select {
	case r := <-result:
		return r.id, r.err
	case <-ctx.Done():
		// A known commit result wins over simultaneous cancellation.
		select {
		case r := <-result:
			return r.id, r.err
		default:
		}
		return nil, w.retire(merr.Wrap(context.Cause(ctx), "Kafka transaction canceled"))
	case <-w.ctx.Done():
		select {
		case r := <-result:
			return r.id, r.err
		default:
		}
		return nil, context.Cause(w.ctx)
	}
}

func (w *kafkaTransactionalWriter) appendRecord(ctx context.Context, msg *kafka.Message) (message.MessageID, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, w.retire(err)
	}
	if err := w.producer.BeginTransaction(); err != nil {
		return nil, w.retire(merr.Wrap(err, "begin Kafka transaction"))
	}
	if err := context.Cause(ctx); err != nil {
		return nil, w.abortAfterError(err, true)
	}
	delivery := make(chan kafka.Event, 1)
	if err := w.producer.Produce(msg, delivery); err != nil {
		return nil, w.abortAfterError(merr.Wrap(err, "enqueue Kafka transaction record"), false)
	}
	var delivered *kafka.Message
	select {
	case event, ok := <-delivery:
		var messageOK bool
		delivered, messageOK = event.(*kafka.Message)
		if !ok || !messageOK || delivered == nil {
			return nil, w.abortAfterError(merr.WrapErrServiceInternal("invalid Kafka transaction delivery report"), true)
		}
	case <-ctx.Done():
		return nil, w.abortAfterError(context.Cause(ctx), true)
	}
	if err := delivered.TopicPartition.Error; err != nil {
		return nil, w.abortAfterError(merr.Wrap(err, "deliver Kafka transaction record"), false)
	}
	if delivered.TopicPartition.Offset < 0 {
		return nil, w.abortAfterError(merr.WrapErrServiceInternal("Kafka transaction delivery has no offset"), true)
	}
	if err := context.Cause(ctx); err != nil {
		return nil, w.abortAfterError(err, true)
	}

	for attempt := 0; attempt < kafkaTransactionAttempts; attempt++ {
		// The fixed SDK only converts a deadline to a native timeout, without
		// observing subsequent cancellation. librdkafka 1.9.1 recommends its
		// remaining transaction timeout (-1) to preserve the commit state machine.
		// The worker retains the handle until this call exits, even if Append
		// has already returned a cancellation error.
		err := w.producer.CommitTransaction(context.Background())
		if err == nil {
			return kafkaID(delivered.TopicPartition.Offset), nil
		}
		err = merr.Wrap(err, "commit Kafka transaction")
		if isFatalKafkaTransactionError(err) {
			return nil, w.retire(err)
		}
		if kafkaTransactionRequiresAbort(err) {
			return nil, w.abortAfterError(err, false)
		}
		if !isRetriableKafkaTransactionError(err) || attempt+1 == kafkaTransactionAttempts {
			// A timed-out commit may still complete. Do not abort or replay its
			// record without an explicit abortable result from the SDK.
			return nil, w.retire(err)
		}
		select {
		case <-ctx.Done():
			return nil, w.retire(errors.WithSecondaryError(err, context.Cause(ctx)))
		case <-time.After(10 * time.Millisecond):
		}
		if ctx.Err() != nil {
			return nil, w.retire(errors.WithSecondaryError(err, context.Cause(ctx)))
		}
	}
	panic("unreachable Kafka transaction retry loop")
}

func (w *kafkaTransactionalWriter) abortAfterError(cause error, forceRetire bool) error {
	if isFatalKafkaTransactionError(cause) {
		return w.retire(cause)
	}
	// A fenced producer can purge its queue, reporting only the purge on the
	// delivery channel. Read the fatal client error before attempting cleanup.
	if fatal := w.producer.GetFatalError(); fatal != nil {
		return w.retire(errors.WithSecondaryError(merr.Wrap(fatal, "Kafka transactional producer failed"), cause))
	}
	for attempt := 0; attempt < kafkaTransactionAttempts; attempt++ {
		// No commit is pending here, or the SDK explicitly required an abort.
		// Cleanup owns the same handle and uses the native remaining timeout.
		err := w.producer.AbortTransaction(context.Background())
		if err == nil {
			if forceRetire || w.ctx.Err() != nil || !canRetryKafkaTransactionRecord(cause) {
				return w.retire(cause)
			}
			return cause
		}
		if !isRetriableKafkaTransactionError(err) || isFatalKafkaTransactionError(err) || attempt+1 == kafkaTransactionAttempts {
			return w.retire(errors.WithSecondaryError(cause, merr.Wrap(err, "abort Kafka transaction")))
		}
		time.Sleep(10 * time.Millisecond)
	}
	panic("unreachable Kafka transaction abort loop")
}

// retire stops admission permanently. The original SDK error remains in the
// cause chain. The WAL adaptor already treats ErrFenced as a terminal writer.
func (w *kafkaTransactionalWriter) retire(cause error) error {
	err := errors.Mark(cause, walimpls.ErrFenced)
	w.cancel(err)
	return err
}

// Close cancels admission and waits for the worker before destroying the handle.
// An in-flight native API cannot be interrupted by Go cancellation, so cleanup
// may wait for transaction.timeout.ms (and bounded retries), not just the caller's
// context deadline. Events must remain drained until producer.Close returns.
func (w *kafkaTransactionalWriter) Close() {
	w.closeOnce.Do(func() {
		w.retire(merr.WrapErrServiceUnavailable("Kafka transactional writer is closed"))
		<-w.gate
		defer func() { w.gate <- struct{}{} }()
		w.producer.Close()
	})
}

type kafkaTransactionErrorFlags interface {
	IsFatal() bool
	IsRetriable() bool
	TxnRequiresAbort() bool
}

func isFatalKafkaTransactionError(err error) bool {
	var flags kafkaTransactionErrorFlags
	if errors.As(err, &flags) && flags.IsFatal() {
		return true
	}
	// Delivery-report errors can carry a code without the richer API flags.
	// The native transaction manager normalizes both broker errors to ErrFenced.
	var coded interface{ Code() kafka.ErrorCode }
	if errors.As(err, &coded) {
		switch coded.Code() {
		case kafka.ErrFenced, kafka.ErrProducerFenced, kafka.ErrInvalidProducerEpoch, kafka.ErrFatal:
			return true
		}
	}
	return false
}

func isRetriableKafkaTransactionError(err error) bool {
	var flags kafkaTransactionErrorFlags
	return errors.As(err, &flags) && flags.IsRetriable()
}

func kafkaTransactionRequiresAbort(err error) bool {
	var flags kafkaTransactionErrorFlags
	return errors.As(err, &flags) && flags.TxnRequiresAbort()
}

func canRetryKafkaTransactionRecord(err error) bool {
	if isRetriableKafkaTransactionError(err) || kafkaTransactionRequiresAbort(err) {
		return true
	}
	var coded interface{ Code() kafka.ErrorCode }
	if errors.As(err, &coded) {
		switch coded.Code() {
		case kafka.ErrQueueFull, kafka.ErrMsgTimedOut, kafka.ErrTimedOut, kafka.ErrTimedOutQueue, kafka.ErrTransport, kafka.ErrAllBrokersDown:
			return true
		}
	}
	return false
}
