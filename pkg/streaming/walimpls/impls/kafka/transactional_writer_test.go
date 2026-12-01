package kafka

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
)

type fakeTransactionalProducer struct {
	mu           sync.Mutex
	calls        []string
	beginErr     error
	produceErr   error
	deliveryErr  error
	fatalErr     error
	commitErrors []error
	abortErrors  []error
	onCommit     func(context.Context) error
	onAbort      func(context.Context) error
	onProduce    func(*kafka.Message, chan kafka.Event) error
}

func (p *fakeTransactionalProducer) record(call string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, call)
}

func (p *fakeTransactionalProducer) count(call string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	var count int
	for _, actual := range p.calls {
		if actual == call {
			count++
		}
	}
	return count
}

func (p *fakeTransactionalProducer) BeginTransaction() error {
	p.record("begin")
	return p.beginErr
}

func (p *fakeTransactionalProducer) Produce(msg *kafka.Message, delivery chan kafka.Event) error {
	p.record("produce")
	if p.onProduce != nil {
		return p.onProduce(msg, delivery)
	}
	if p.produceErr != nil {
		return p.produceErr
	}
	delivery <- &kafka.Message{TopicPartition: kafka.TopicPartition{Offset: kafka.Offset(73), Error: p.deliveryErr}}
	return nil
}

func (p *fakeTransactionalProducer) CommitTransaction(ctx context.Context) error {
	p.record("commit")
	if p.onCommit != nil {
		return p.onCommit(ctx)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.commitErrors) == 0 {
		return nil
	}
	err := p.commitErrors[0]
	p.commitErrors = p.commitErrors[1:]
	return err
}

func (p *fakeTransactionalProducer) AbortTransaction(ctx context.Context) error {
	p.record("abort")
	if p.onAbort != nil {
		return p.onAbort(ctx)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.abortErrors) == 0 {
		return nil
	}
	err := p.abortErrors[0]
	p.abortErrors = p.abortErrors[1:]
	return err
}

func (p *fakeTransactionalProducer) GetFatalError() error { return p.fatalErr }

func (p *fakeTransactionalProducer) Close() { p.record("close") }

// The SDK's transaction APIs populate these flags from rd_kafka_error_t.
// kafka.NewError only permits constructing the fatal flag, so fakes implement
// the same flag methods for retriable and abortable API responses.
type fakeKafkaTransactionError struct {
	error
	retriable bool
	abortable bool
}

func (e fakeKafkaTransactionError) Unwrap() error          { return e.error }
func (e fakeKafkaTransactionError) IsFatal() bool          { return false }
func (e fakeKafkaTransactionError) IsRetriable() bool      { return e.retriable }
func (e fakeKafkaTransactionError) TxnRequiresAbort() bool { return e.abortable }

func transactionalTestRecord() *kafka.Message {
	topic := "test-channel"
	return &kafka.Message{TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: 0}, Value: []byte("record")}
}

func waitTransactionalSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(3 * time.Second):
		t.Fatal("transactional writer did not reach the expected operation")
	}
}

func TestKafkaTransactionalWriterAcknowledgesOnlyAfterCommit(t *testing.T) {
	committing, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	p := &fakeTransactionalProducer{onCommit: func(ctx context.Context) error {
		// A Go deadline is not passed to this native API: fixed librdkafka
		// uses the remaining configured transaction timeout.
		_, deadline := ctx.Deadline()
		require.False(t, deadline)
		close(committing)
		<-release
		return nil
	}}
	w := newKafkaTransactionalWriter(p)
	t.Cleanup(w.Close)
	result := make(chan kafkaTransactionResult, 1)
	go func() {
		id, err := w.Append(t.Context(), transactionalTestRecord())
		result <- kafkaTransactionResult{id, err}
	}()
	waitTransactionalSignal(t, committing)
	select {
	case <-result:
		t.Fatal("delivery acknowledgement escaped before transaction commit")
	default:
	}
	unblock()
	r := <-result
	require.NoError(t, r.err)
	require.Equal(t, kafkaID(73), r.id)
	require.Equal(t, 1, p.count("produce"))
}

func TestKafkaTransactionalWriterRetriesSameCommit(t *testing.T) {
	cause := errors.New("commit response timed out")
	p := &fakeTransactionalProducer{commitErrors: []error{fakeKafkaTransactionError{error: cause, retriable: true}, nil}}
	w := newKafkaTransactionalWriter(p)
	t.Cleanup(w.Close)
	id, err := w.Append(t.Context(), transactionalTestRecord())
	require.NoError(t, err)
	require.Equal(t, kafkaID(73), id)
	require.Equal(t, 1, p.count("begin"))
	require.Equal(t, 1, p.count("produce"))
	require.Equal(t, 2, p.count("commit"))
	require.Zero(t, p.count("abort"))
}

func TestKafkaTransactionalWriterRetiresUnknownCommitResult(t *testing.T) {
	cause := errors.New("commit response unavailable")
	retriable := fakeKafkaTransactionError{error: cause, retriable: true}
	p := &fakeTransactionalProducer{commitErrors: []error{retriable, retriable, retriable}}
	w := newKafkaTransactionalWriter(p)
	t.Cleanup(w.Close)
	id, err := w.Append(t.Context(), transactionalTestRecord())
	require.Nil(t, id)
	require.ErrorIs(t, err, cause)
	require.True(t, errors.Is(err, walimpls.ErrFenced), "%v", err)
	require.Equal(t, kafkaTransactionAttempts, p.count("commit"))
	require.Zero(t, p.count("abort"), "a possibly committed transaction must not be aborted")
	_, err = w.Append(t.Context(), transactionalTestRecord())
	require.True(t, errors.Is(err, walimpls.ErrFenced), "%v", err)
	require.ErrorIs(t, err, cause)
	require.Equal(t, 1, p.count("produce"), "retired writers must not replay the record")
}

func TestKafkaTransactionalWriterAbortsOnlyExplicitlyAbortableCommit(t *testing.T) {
	cause := errors.New("transaction must be aborted")
	p := &fakeTransactionalProducer{commitErrors: []error{fakeKafkaTransactionError{error: cause, abortable: true}, nil}}
	w := newKafkaTransactionalWriter(p)
	t.Cleanup(w.Close)
	id, err := w.Append(t.Context(), transactionalTestRecord())
	require.Nil(t, id)
	require.ErrorIs(t, err, cause)
	require.False(t, errors.Is(err, walimpls.ErrFenced), "%v", err)
	require.Equal(t, 1, p.count("abort"))
	id, err = w.Append(t.Context(), transactionalTestRecord())
	require.NoError(t, err)
	require.Equal(t, kafkaID(73), id)
	require.Equal(t, 2, p.count("begin"))
}

func TestKafkaTransactionalWriterRecognizesSDKFencingCodes(t *testing.T) {
	for _, code := range []kafka.ErrorCode{kafka.ErrFenced, kafka.ErrProducerFenced, kafka.ErrInvalidProducerEpoch, kafka.ErrFatal} {
		t.Run(code.String(), func(t *testing.T) {
			cause := kafka.NewError(code, "producer cannot continue", false)
			p := &fakeTransactionalProducer{commitErrors: []error{cause}}
			w := newKafkaTransactionalWriter(p)
			t.Cleanup(w.Close)
			_, err := w.Append(t.Context(), transactionalTestRecord())
			require.ErrorIs(t, err, cause)
			require.True(t, errors.Is(err, walimpls.ErrFenced), "%v", err)
			require.Zero(t, p.count("abort"))
			_, err = w.Append(t.Context(), transactionalTestRecord())
			require.True(t, errors.Is(err, walimpls.ErrFenced), "%v", err)
			require.Equal(t, 1, p.count("begin"))
		})
	}
}

func TestKafkaTransactionalWriterRecognizesFatalErrorBehindPurgedDelivery(t *testing.T) {
	fenced := kafka.NewError(kafka.ErrFenced, "producer fenced", true)
	purged := kafka.NewError(kafka.ErrPurgeQueue, "record purged from queue", false)
	p := &fakeTransactionalProducer{deliveryErr: purged, fatalErr: fenced}
	w := newKafkaTransactionalWriter(p)
	t.Cleanup(w.Close)

	id, err := w.Append(t.Context(), transactionalTestRecord())
	require.Nil(t, id)
	require.ErrorIs(t, err, fenced)
	require.True(t, errors.Is(err, walimpls.ErrFenced), "%v", err)
	require.Contains(t, fmt.Sprintf("%+v", err), purged.Error())
	require.Zero(t, p.count("abort"))
	require.Zero(t, p.count("commit"))
	_, err = w.Append(t.Context(), transactionalTestRecord())
	require.ErrorIs(t, err, fenced)
	require.Equal(t, 1, p.count("begin"))
}

func TestKafkaTransactionalWriterConfirmedAbortAllowsRecordRetry(t *testing.T) {
	for _, enqueue := range []bool{true, false} {
		t.Run(map[bool]string{true: "queue_full", false: "delivery_timeout"}[enqueue], func(t *testing.T) {
			p := &fakeTransactionalProducer{}
			cause := kafka.NewError(kafka.ErrMsgTimedOut, "record delivery timed out", false)
			if enqueue {
				cause = kafka.NewError(kafka.ErrQueueFull, "producer queue full", false)
				p.produceErr = cause
			} else {
				p.deliveryErr = cause
			}
			w := newKafkaTransactionalWriter(p)
			t.Cleanup(w.Close)
			_, err := w.Append(t.Context(), transactionalTestRecord())
			require.ErrorIs(t, err, cause)
			require.False(t, errors.Is(err, walimpls.ErrFenced), "%v", err)
			require.Equal(t, 1, p.count("abort"))
			require.Zero(t, p.count("commit"))
			p.produceErr, p.deliveryErr = nil, nil
			_, err = w.Append(t.Context(), transactionalTestRecord())
			require.NoError(t, err)
		})
	}
}

func TestKafkaTransactionalWriterAbortFailureRetiresWriter(t *testing.T) {
	cause := kafka.NewError(kafka.ErrMsgTimedOut, "record timed out", false)
	abortErr := errors.New("abort result unknown")
	p := &fakeTransactionalProducer{deliveryErr: cause, abortErrors: []error{abortErr}}
	w := newKafkaTransactionalWriter(p)
	t.Cleanup(w.Close)
	_, err := w.Append(t.Context(), transactionalTestRecord())
	require.ErrorIs(t, err, cause)
	require.Contains(t, fmt.Sprintf("%+v", err), abortErr.Error())
	require.True(t, errors.Is(err, walimpls.ErrFenced), "%v", err)
	_, err = w.Append(t.Context(), transactionalTestRecord())
	require.True(t, errors.Is(err, walimpls.ErrFenced), "%v", err)
	require.Equal(t, 1, p.count("produce"))
}

func TestKafkaTransactionalWriterCanceledGateDoesNotAffectActiveAppend(t *testing.T) {
	committing, release := make(chan struct{}), make(chan struct{})
	var entered, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	p := &fakeTransactionalProducer{onCommit: func(context.Context) error {
		entered.Do(func() { close(committing) })
		<-release
		return nil
	}}
	w := newKafkaTransactionalWriter(p)
	t.Cleanup(w.Close)
	first := make(chan error, 1)
	go func() { _, err := w.Append(t.Context(), transactionalTestRecord()); first <- err }()
	waitTransactionalSignal(t, committing)
	ctx, cancel := context.WithCancel(t.Context())
	second := make(chan error, 1)
	go func() { _, err := w.Append(ctx, transactionalTestRecord()); second <- err }()
	cancel()
	err := <-second
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, errors.Is(err, walimpls.ErrFenced), "%v", err)
	require.Equal(t, 1, p.count("begin"))
	unblock()
	require.NoError(t, <-first)
	_, err = w.Append(t.Context(), transactionalTestRecord())
	require.NoError(t, err)
}

func TestKafkaTransactionalWriterCloseWaitsForNativeCommit(t *testing.T) {
	committing, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	p := &fakeTransactionalProducer{onCommit: func(context.Context) error {
		close(committing)
		<-release // Like the native API, this ignores subsequent Go cancellation.
		return nil
	}}
	w := newKafkaTransactionalWriter(p)
	t.Cleanup(w.Close)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	appendResult := make(chan error, 1)
	go func() { _, err := w.Append(ctx, transactionalTestRecord()); appendResult <- err }()
	waitTransactionalSignal(t, committing)
	cancel()
	err := <-appendResult
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, errors.Is(err, walimpls.ErrFenced), "%v", err)
	closing := make(chan struct{})
	go func() { w.Close(); close(closing) }()
	require.Zero(t, p.count("close"), "the native operation still owns its producer")
	unblock()
	waitTransactionalSignal(t, closing)
	w.Close()
	require.Equal(t, 1, p.count("close"))
	_, err = w.Append(t.Context(), transactionalTestRecord())
	require.True(t, errors.Is(err, walimpls.ErrFenced), "%v", err)
	require.Equal(t, 1, p.count("produce"))
}

func TestKafkaTransactionalWriterCloseCancelsDeliveryAndWaitsForAbort(t *testing.T) {
	producing, aborting, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	p := &fakeTransactionalProducer{
		onProduce: func(*kafka.Message, chan kafka.Event) error { close(producing); return nil },
		onAbort:   func(context.Context) error { close(aborting); <-release; return nil },
	}
	w := newKafkaTransactionalWriter(p)
	t.Cleanup(w.Close)
	appendResult := make(chan error, 1)
	go func() { _, err := w.Append(t.Context(), transactionalTestRecord()); appendResult <- err }()
	waitTransactionalSignal(t, producing)
	closing := make(chan struct{})
	go func() { w.Close(); close(closing) }()
	waitTransactionalSignal(t, aborting)
	err := <-appendResult
	require.True(t, errors.Is(err, walimpls.ErrFenced), "%v", err)
	require.Zero(t, p.count("close"))
	unblock()
	waitTransactionalSignal(t, closing)
	require.Equal(t, 1, p.count("close"))
	require.Zero(t, p.count("commit"))
}
