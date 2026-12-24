package producer

import (
	"context"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/cockroachdb/errors"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus/internal/distributed/streaming/internal/errs"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler/producer"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler/registry"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var errGracefulShutdown = errors.New("graceful shutdown")

// ProducerOptions is the options for creating a producer.
type ProducerOptions struct {
	OnSchemaVersionMismatch func(vchannel string)
	PChannel                string
}

type ProduceOption struct {
	IdempotencyKey string
}

// NewResumableProducer creates a new producer.
// Provide an auto resuming producer.
func NewResumableProducer(f factory, opts *ProducerOptions) *ResumableProducer {
	ctx, cancel := context.WithCancel(context.Background())
	p := &ResumableProducer{
		ctx:            ctx,
		cancel:         cancel,
		stopResumingCh: make(chan struct{}),
		resumingExitCh: make(chan struct{}),
		lifetime:       typeutil.NewLifetime(),
		opts:           opts,
		producer:       newProducerWithResumingError(opts.PChannel), // lazy initialized.
		cond:           syncutil.NewContextCond(&sync.Mutex{}),
		factory:        f,
		metrics:        newResumingProducerMetrics(opts.PChannel),
		rateLimiter:    newProduceRateLimiter(opts.PChannel),
	}
	p.SetLogger(mlog.With(mlog.FieldPChannel(opts.PChannel)))
	go p.resumeLoop()
	return p
}

// factory is a factory used to create a new underlying streamingnode producer.
type factory func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error)

// ResumableProducer is implementation for producing message to streaming service.
// ResumableProducer select a right streaming node to produce automatically.
// ResumableProducer will do automatic resume from stream broken and streaming node re-balance.
// All error in these package should be marked by streaming/errs package.
type ResumableProducer struct {
	mlog.Binder
	ctx            context.Context
	cancel         context.CancelFunc
	resumingExitCh chan struct{}
	stopResumingCh chan struct{} // Q: why do not use ctx directly?
	// A: cancel the ctx will cancel the underlying running producer.
	// Use producer Close is better way to stop producer.

	lifetime *typeutil.Lifetime
	opts     *ProducerOptions

	producer producerWithResumingError
	cond     *syncutil.ContextCond

	// factory is used to create a new producer.
	factory factory

	metrics *resumingProducerMetrics

	rateLimiter *produceRateLimiter
}

// BeginProduce begins a new produce task.
func (p *ResumableProducer) BeginProduce(ctx context.Context, msgs ...message.MutableMessage) (*ProduceGuard, error) {
	return p.BeginProduceWithOptions(ctx, msgs)
}

func (p *ResumableProducer) BeginProduceWithOptions(ctx context.Context, msgs []message.MutableMessage, opts ...ProduceOption) (*ProduceGuard, error) {
	if len(msgs) == 0 {
		panic("begin produce with no messages")
	}
	vchannel := msgs[0].VChannel()
	isNotDML := !msgs[0].MessageType().IsDMLMessageType()
	for i := 1; i < len(msgs); i++ {
		if msgs[i].VChannel() != vchannel {
			panic("begin produce with messages of different vchannels")
		}
		if !msgs[i].MessageType().IsDMLMessageType() {
			isNotDML = true
		}
	}
	if isNotDML {
		return &ProduceGuard{
			producer: p,
			msgs:     msgs,
			opts:     opts,
			r:        nil,
		}, nil
	}

	r, err := p.rateLimiter.RequestReservation(ctx, msgs...)
	if err != nil {
		return nil, err
	}
	return &ProduceGuard{
		producer: p,
		msgs:     msgs,
		opts:     opts,
		r:        r,
	}, nil
}

func (p *ResumableProducer) produceInternal(ctx context.Context, msg message.MutableMessage) (result *types.AppendResult, err error) {
	if !p.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, errors.Wrapf(errs.ErrClosed, "produce on closed producer")
	}
	defer p.lifetime.Done()

	// Transactions retry the same message after transport failures. A local
	// autocommit CAS has no transaction identity to recover its outcome: a
	// resend could conflict with its own successful first append.
	localCAS := isLocalCASAutocommit(msg)
	// Transport failures retry this same message. Only the server's business
	// error decides whether the caller may replay a transaction with a new ID.
	var retryBackoff time.Duration
	for {
		if err := ctx.Err(); err != nil {
			return nil, errors.Mark(err, errs.ErrCanceledOrDeadlineExceed)
		}
		// get producer.
		producerHandler, err := p.producer.GetProducerAfterAvailable(ctx)
		if err != nil {
			return nil, err
		}
		appendCtx, span := p.startDistAppendSpanIfRemote(ctx, producerHandler, msg)
		produceResult, err := producerHandler.Append(appendCtx, msg)
		if sErr := status.AsStreamingError(err); sErr != nil && sErr.IsSchemaVersionMismatch() && p.opts.OnSchemaVersionMismatch != nil {
			p.opts.OnSchemaVersionMismatch(msg.VChannel())
		}
		if span != nil {
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
			}
			span.End()
		}
		if err == nil {
			return produceResult, nil
		}
		if localCAS && !status.IsAppendNotSubmitted(err) && !isDefiniteCASAppendRejection(err) {
			return nil, errors.Mark(status.MarkAppendOutcomeUnknown(err), errs.ErrUnrecoverable)
		}
		// It's ok to stop retry if the error is canceled or deadline exceed.
		if status.IsCanceled(err) {
			return nil, errors.Mark(err, errs.ErrCanceledOrDeadlineExceed)
		}
		if sErr := status.AsStreamingError(err); sErr != nil {
			if sErr.IsPartialUpdateRetryableCAS() {
				// Proxy must re-query and rebuild the row instead of retrying the
				// transaction with stale merged fields.
				return nil, err
			}
			// if the error is txn unavailable or unrecoverable error,
			// it cannot be retried forever.
			// we should mark it and return.
			if sErr.IsUnrecoverable() {
				return nil, errors.Mark(err, errs.ErrUnrecoverable)
			}
			if sErr.IsIgnoredOperation() {
				return nil, errors.Mark(err, errs.ErrIgnoredOperation)
			}
			if sErr.IsRateLimitRejected() {
				// current message is rate limit rejected, wait until the rate limit is available.
				if err := p.rateLimiter.WaitUntilAvailable(ctx); err != nil {
					return nil, errors.Mark(err, errs.ErrCanceledOrDeadlineExceed)
				}
				retryBackoff = 0
				continue // Admission rejection did not reach WAL.
			}
			if (sErr.IsFenced() || sErr.IsOnShutdown()) && producerHandler.IsAvailable() {
				// A local WAL can reject writes during SealHandoff or the
				// fenced grace window before availableCtx closes; park until it
				// becomes unavailable or the caller cancels instead of spinning.
				select {
				case <-ctx.Done():
					return nil, errors.Mark(ctx.Err(), errs.ErrCanceledOrDeadlineExceed)
				case <-producerHandler.Available():
				}
			}
		}
		// If the producer stream stays open after a retryable STREAMING_CODE_INNER
		// error (such as a transient KMS outage), back off before retrying instead
		// of spin-hammering StreamingNode and its dependencies.
		if sErr := status.AsStreamingError(err); sErr != nil && sErr.Code == streamingpb.StreamingCode_STREAMING_CODE_INNER && producerHandler.IsAvailable() {
			if retryBackoff == 0 {
				retryBackoff = 50 * time.Millisecond
			} else {
				retryBackoff = min(retryBackoff*2, 2*time.Second)
			}
			timer := time.NewTimer(retryBackoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, errors.Mark(ctx.Err(), errs.ErrCanceledOrDeadlineExceed)
			case <-timer.C:
			}
		} else {
			retryBackoff = 0
		}
	}
}

func isLocalCASAutocommit(msg message.MutableMessage) bool {
	return msg.MessageType() == message.MessageTypeUpsert && message.HasPartialUpdateCAS(msg) &&
		msg.TxnContext() == nil && msg.ReplicateHeader() == nil
}

// These server responses originate before persistence on this append path.
// Shutdown, fencing, cancellation and transport errors can also arise after
// submission and do not establish an abort, even with an idempotency key:
// a bounded window miss cannot establish the outcome of an earlier attempt.
func isDefiniteCASAppendRejection(err error) bool {
	se := status.AsStreamingError(err)
	return se.IsPartialUpdateRetryableCAS() || se.IsUnrecoverable() ||
		se.IsRateLimitRejected() || se.IsWrongStreamingNode() || se.IsIgnoredOperation()
}

func (p *ResumableProducer) startDistAppendSpanIfRemote(ctx context.Context, producerHandler handler.Producer, msg message.MutableMessage) (context.Context, trace.Span) {
	if isLocalProducer(producerHandler) {
		return ctx, nil
	}
	return message.StartSpanForMessage(ctx, msg, message.SpanNameWALDistAppend)
}

func isLocalProducer(producerHandler handler.Producer) bool {
	if pm, ok := producerHandler.(producerWithMetrics); ok {
		return registry.IsLocal(pm.Producer)
	}
	return registry.IsLocal(producerHandler)
}

// resumeLoop is used to resume producer from error.
func (p *ResumableProducer) resumeLoop() {
	defer func() {
		p.Logger().Info(p.ctx, "stop resuming")
		p.metrics.IntoUnavailable()
		close(p.resumingExitCh)
	}()

	for {
		p.metrics.IntoUnavailable()
		producer, err := p.createNewProducer()
		p.producer.SwapProducer(producer, err)
		if err != nil {
			return
		}
		p.metrics.IntoAvailable()

		// Wait until the new producer is unavailable, trigger a new swap operation.
		if err := p.waitUntilUnavailable(producer); err != nil {
			p.producer.SwapProducer(nil, err)
			return
		}
	}
}

// waitUntilUnavailable is used to wait until the producer is unavailable or context canceled.
func (p *ResumableProducer) waitUntilUnavailable(producer handler.Producer) error {
	select {
	case <-p.stopResumingCh:
		return errGracefulShutdown
	case <-p.ctx.Done():
		return p.ctx.Err()
	case <-producer.Available():
		// Wait old producer unavailable, trigger a new resuming operation.
		p.Logger().Warn(p.ctx, "producer encounter error, try to resume...")
		return nil
	}
}

// createNewProducer is used to open a new stream producer with backoff.
func (p *ResumableProducer) createNewProducer() (producer.Producer, error) {
	backoff := backoff.NewExponentialBackOff()
	backoff.InitialInterval = 100 * time.Millisecond
	backoff.MaxInterval = 10 * time.Second
	backoff.MaxElapsedTime = 0
	backoff.Reset()

	for {
		// Create a new producer.
		// a underlying stream producer life time should be equal to the resumable producer.
		// so ctx of resumable producer is passed to underlying stream producer creation.
		producerHandler, err := p.factory(p.ctx, &handler.ProducerOptions{
			PChannel:          p.opts.PChannel,
			RateLimitObserver: p.rateLimiter,
		})

		// Can not resumable:
		// 1. context canceled: the resumable producer is closed.
		// 2. ErrClientClosed: the underlying handlerClient is closed.
		if errors.IsAny(err, context.Canceled, handler.ErrClientClosed) {
			return nil, err
		}

		// Otherwise, perform a resuming operation.
		if err != nil {
			nextBackoff := backoff.NextBackOff()
			p.Logger().Warn(p.ctx, "create producer failed, retry...", mlog.Err(err), mlog.Duration("nextRetryInterval", nextBackoff))
			time.Sleep(nextBackoff)
			continue
		}
		return producerHandler, nil
	}
}

// gracefulClose graceful close the producer.
func (p *ResumableProducer) gracefulClose() error {
	p.lifetime.SetState(typeutil.LifetimeStateStopped)
	p.lifetime.Wait()
	// close the stop resuming background to avoid create new producer.
	close(p.stopResumingCh)

	select {
	case <-p.resumingExitCh:
		return nil
	case <-time.After(50 * time.Millisecond):
		return context.DeadlineExceeded
	}
}

// Close close the producer.
func (p *ResumableProducer) Close() {
	if err := p.gracefulClose(); err != nil {
		p.Logger().Warn(p.ctx, "graceful close a producer fail, force close is applied")
	}

	// cancel is always need to be called, even graceful close is success.
	// force close is applied by cancel context if graceful close is failed.
	p.cancel()
	<-p.resumingExitCh
	p.metrics.Close()
}
