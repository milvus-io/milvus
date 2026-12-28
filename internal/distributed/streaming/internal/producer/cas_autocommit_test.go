package producer

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus/internal/distributed/streaming/internal/errs"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/handler/mock_producer"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/mock_wal"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler"
	handlerproducer "github.com/milvus-io/milvus/internal/streamingnode/client/handler/producer"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler/registry"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func producerCASUpsert(t *testing.T) message.MutableMessage {
	t.Helper()
	b := message.NewUpsertMessageBuilderV2().WithVChannel("test-v").
		WithHeader(&message.UpsertMessageHeader{CollectionId: 1}).
		WithBody(&message.UpsertMessageBody{})
	require.NoError(t, b.AddPartialUpdateCAS(validProducerPartialUpdateCAS()))
	return b.MustBuildMutable()
}

func casTestProducer(t *testing.T, p *mock_producer.MockProducer) *ResumableProducer {
	t.Helper()
	p.EXPECT().Available().Return(make(chan struct{})).Maybe()
	p.EXPECT().IsAvailable().Return(true).Maybe()
	p.EXPECT().Close().Return().Maybe()
	rp := NewResumableProducer(func(context.Context, *handler.ProducerOptions) (handlerproducer.Producer, error) {
		return p, nil
	}, &ProducerOptions{PChannel: "test"})
	t.Cleanup(rp.Close)
	return rp
}

func TestCASUpsertGuardUsesOneAutocommit(t *testing.T) {
	p := mock_producer.NewMockProducer(t)
	want := &types.AppendResult{TimeTick: 123}
	p.EXPECT().Append(mock.Anything, mock.MatchedBy(func(m message.MutableMessage) bool {
		return m.MessageType() == message.MessageTypeUpsert && message.HasPartialUpdateCAS(m) && m.TxnContext() == nil
	})).Return(want, nil).Once()
	g := &ProduceGuard{producer: casTestProducer(t, p), msgs: []message.MutableMessage{producerCASUpsert(t)}}
	got, err := g.commit(t.Context())
	require.NoError(t, err)
	require.Same(t, want, got)
}

func TestCASAutocommitDoesNotResendAmbiguousAppend(t *testing.T) {
	for _, cause := range []error{
		io.ErrUnexpectedEOF, context.Canceled, context.DeadlineExceeded,
		status.NewUnknownError("request sent but no response returned"), status.NewInner("stream closed"),
		status.NewChannelFenced("test"), status.NewOnShutdownError("recv arm closed"),
	} {
		t.Run(cause.Error(), func(t *testing.T) {
			p := mock_producer.NewMockProducer(t)
			// The server may have committed before the response was lost. A
			// second call would return a CAS conflict with that first write.
			p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, cause).Once()
			rp := casTestProducer(t, p)
			_, err := rp.produceInternal(t.Context(), producerCASUpsert(t))
			require.True(t, status.IsAppendOutcomeUnknown(err), "%v", err)
			require.ErrorIs(t, err, cause)
		})
	}
}

func TestCASAutocommitPreservesAdmissionRejections(t *testing.T) {
	for _, cause := range []error{
		status.NewPartialUpdateRetryable("conflict"),
		status.NewSchemaVersionMismatch("schema changed"), status.NewInvalidArgument("malformed body"),
		status.NewUnrecoverableError("malformed proof"), status.NewReplicateViolation("secondary"),
	} {
		t.Run(cause.Error(), func(t *testing.T) {
			p := mock_producer.NewMockProducer(t)
			p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, cause).Once()
			_, err := casTestProducer(t, p).produceInternal(t.Context(), producerCASUpsert(t))
			require.ErrorIs(t, err, cause)
			require.False(t, status.IsAppendOutcomeUnknown(err))
		})
	}
}

func TestCASAutocommitRetriesDefiniteNonAdmission(t *testing.T) {
	for _, cause := range []error{
		status.NewRateLimitRejected("pressure"), status.NewChannelNotExist("test"),
		status.NewUnmatchedChannelTerm("test", 1, 2),
	} {
		t.Run(cause.Error(), func(t *testing.T) {
			p := mock_producer.NewMockProducer(t)
			first := p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, cause).Once()
			p.EXPECT().Append(mock.Anything, mock.Anything).Return(&types.AppendResult{TimeTick: 123}, nil).Once().NotBefore(first)
			result, err := casTestProducer(t, p).produceInternal(t.Context(), producerCASUpsert(t))
			require.NoError(t, err)
			require.EqualValues(t, 123, result.TimeTick)
		})
	}
}

func TestTransactionalCASStillResendsSameBody(t *testing.T) {
	p := mock_producer.NewMockProducer(t)
	first := p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, io.ErrUnexpectedEOF).Once()
	p.EXPECT().Append(mock.Anything, mock.Anything).Return(&types.AppendResult{TimeTick: 123}, nil).Once().NotBefore(first)
	_, err := casTestProducer(t, p).produceInternal(t.Context(), producerCASUpsert(t).WithTxnContext(message.TxnContext{TxnID: 7}))
	require.NoError(t, err)
}

func TestCASAutocommitCancelDoesNotRaceMessageProperties(t *testing.T) {
	p := mock_producer.NewMockProducer(t)
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:     trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		TraceFlags: trace.FlagsSampled,
	})
	tracedCtx := trace.ContextWithRemoteSpanContext(context.Background(), sc)

	var wg sync.WaitGroup
	p.EXPECT().Append(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, m message.MutableMessage) (*types.AppendResult, error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 64; i++ {
				message.OverwriteTraceContext(tracedCtx, m)
			}
		}()
		return nil, context.Canceled
	}).Once()

	rp := casTestProducer(t, p)
	_, err := rp.produceInternal(t.Context(), producerCASUpsert(t))
	wg.Wait()
	require.True(t, status.IsAppendOutcomeUnknown(err), "%v", err)
	require.ErrorIs(t, err, context.Canceled)
}

func TestCASAutocommitRetriesPreSubmissionFailures(t *testing.T) {
	for _, cause := range []error{
		status.NewOnShutdownError("producer client is shutting down"),
		status.NewChannelFenced("test"),
		status.NewInner("producer send arm is closed"),
		status.NewInner("producer recv arm is closed"),
	} {
		t.Run(cause.Error(), func(t *testing.T) {
			availCh := make(chan struct{})
			var available atomic.Bool
			available.Store(true)
			firstP := mock_producer.NewMockProducer(t)
			firstP.EXPECT().Available().Return(availCh).Maybe()
			firstP.EXPECT().IsAvailable().RunAndReturn(available.Load).Maybe()
			firstP.EXPECT().Close().Return().Maybe()
			firstP.EXPECT().Append(mock.Anything, mock.Anything).RunAndReturn(func(context.Context, message.MutableMessage) (*types.AppendResult, error) {
				if available.Swap(false) {
					close(availCh)
				}
				return nil, status.MarkAppendNotSubmitted(cause)
			}).Once()

			secondP := mock_producer.NewMockProducer(t)
			secondP.EXPECT().Available().Return(make(chan struct{})).Maybe()
			secondP.EXPECT().IsAvailable().Return(true).Maybe()
			secondP.EXPECT().Close().Return().Maybe()
			secondP.EXPECT().Append(mock.Anything, mock.Anything).Return(&types.AppendResult{TimeTick: 123}, nil).Once()

			var calls atomic.Int32
			rp := NewResumableProducer(func(context.Context, *handler.ProducerOptions) (handlerproducer.Producer, error) {
				if calls.Add(1) == 1 {
					return firstP, nil
				}
				return secondP, nil
			}, &ProducerOptions{PChannel: "test"})
			t.Cleanup(rp.Close)

			result, err := rp.produceInternal(t.Context(), producerCASUpsert(t))
			require.NoError(t, err)
			require.EqualValues(t, 123, result.TimeTick)
		})
	}
}

func TestCASAutocommitPreservesPreSubmissionCancel(t *testing.T) {
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		t.Run(cause.Error(), func(t *testing.T) {
			p := mock_producer.NewMockProducer(t)
			p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, status.MarkAppendNotSubmitted(cause)).Once()
			_, err := casTestProducer(t, p).produceInternal(t.Context(), producerCASUpsert(t))
			require.True(t, errors.Is(err, errs.ErrCanceledOrDeadlineExceed))
			require.ErrorIs(t, err, cause)
			require.False(t, status.IsAppendOutcomeUnknown(err))
		})
	}
}

type casTestLocalWALManager struct {
	wal wal.WAL
}

func (m *casTestLocalWALManager) GetAvailableWAL(types.PChannelInfo) (wal.WAL, error) {
	return m.wal, nil
}

func (m *casTestLocalWALManager) Metrics() (*types.StreamingNodeMetrics, error) {
	return &types.StreamingNodeMetrics{}, nil
}

func newLocalCASProducerHandler(t *testing.T, mockWAL *mock_wal.MockWAL) handlerproducer.Producer {
	t.Helper()
	paramtable.Init()
	paramtable.SetLocalComponentEnabled(typeutil.StreamingNodeRole)
	registry.ResetRegisterLocalWALManager()
	t.Cleanup(registry.ResetRegisterLocalWALManager)
	registry.RegisterLocalWALManager(&casTestLocalWALManager{wal: mockWAL})

	localWAL, err := registry.GetLocalAvailableWAL(types.PChannelInfo{Name: "test", Term: 1})
	require.NoError(t, err)
	require.True(t, registry.IsLocal(localWAL))
	localProd, ok := any(localWAL).(handlerproducer.Producer)
	require.True(t, ok)
	return localProd
}

func TestCASAutocommitLocalWALPreAndPostSubmission(t *testing.T) {
	t.Run("retries pre-submission fenced and shutdown after WAL turns unavailable", func(t *testing.T) {
		for _, cause := range []error{
			status.NewOnShutdownError("wal is on shutdown"),
			status.NewChannelFenced("test"),
		} {
			t.Run(cause.Error(), func(t *testing.T) {
				unavailCh := make(chan struct{})
				var available atomic.Bool
				available.Store(true)
				firstMW := mock_wal.NewMockWAL(t)
				firstMW.EXPECT().Unavailable().Return(unavailCh).Maybe()
				firstMW.EXPECT().IsAvailable().RunAndReturn(available.Load).Maybe()
				firstMW.EXPECT().Close().Return().Maybe()
				firstMW.EXPECT().Append(mock.Anything, mock.Anything).RunAndReturn(func(context.Context, message.MutableMessage) (*types.AppendResult, error) {
					go func() {
						time.Sleep(10 * time.Millisecond)
						if available.Swap(false) {
							close(unavailCh)
						}
					}()
					return nil, status.MarkAppendNotSubmitted(cause)
				}).Once()

				secondMW := mock_wal.NewMockWAL(t)
				secondMW.EXPECT().Unavailable().Return(make(chan struct{})).Maybe()
				secondMW.EXPECT().IsAvailable().Return(true).Maybe()
				secondMW.EXPECT().Close().Return().Maybe()
				secondMW.EXPECT().Append(mock.Anything, mock.Anything).Return(&types.AppendResult{TimeTick: 456}, nil).Once()

				firstProd := newLocalCASProducerHandler(t, firstMW)
				secondProd := newLocalCASProducerHandler(t, secondMW)
				var calls atomic.Int32
				rp := NewResumableProducer(func(context.Context, *handler.ProducerOptions) (handlerproducer.Producer, error) {
					if calls.Add(1) == 1 {
						return firstProd, nil
					}
					return secondProd, nil
				}, &ProducerOptions{PChannel: "test"})
				t.Cleanup(rp.Close)

				result, err := rp.produceInternal(t.Context(), producerCASUpsert(t))
				require.NoError(t, err)
				require.EqualValues(t, 456, result.TimeTick)
			})
		}
	})

	t.Run("fenced local WAL parks during grace period and honors caller deadline", func(t *testing.T) {
		mw := mock_wal.NewMockWAL(t)
		mw.EXPECT().Unavailable().Return(make(chan struct{})).Maybe()
		mw.EXPECT().IsAvailable().Return(true).Maybe()
		mw.EXPECT().Close().Return().Maybe()
		mw.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, status.MarkAppendNotSubmitted(status.NewChannelFenced("test"))).Once()

		localProd := newLocalCASProducerHandler(t, mw)
		rp := NewResumableProducer(func(context.Context, *handler.ProducerOptions) (handlerproducer.Producer, error) {
			return localProd, nil
		}, &ProducerOptions{PChannel: "test"})
		t.Cleanup(rp.Close)

		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		_, err := rp.produceInternal(ctx, producerCASUpsert(t))
		require.True(t, errors.Is(err, errs.ErrCanceledOrDeadlineExceed))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.False(t, status.IsAppendOutcomeUnknown(err))
	})

	t.Run("preserves pre-submission deadline exceeded", func(t *testing.T) {
		mw := mock_wal.NewMockWAL(t)
		mw.EXPECT().Unavailable().Return(make(chan struct{})).Maybe()
		mw.EXPECT().IsAvailable().Return(true).Maybe()
		mw.EXPECT().Close().Return().Maybe()
		mw.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, status.MarkAppendNotSubmitted(context.DeadlineExceeded)).Once()

		localProd := newLocalCASProducerHandler(t, mw)
		rp := NewResumableProducer(func(context.Context, *handler.ProducerOptions) (handlerproducer.Producer, error) {
			return localProd, nil
		}, &ProducerOptions{PChannel: "test"})
		t.Cleanup(rp.Close)

		_, err := rp.produceInternal(t.Context(), producerCASUpsert(t))
		require.True(t, errors.Is(err, errs.ErrCanceledOrDeadlineExceed))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.False(t, status.IsAppendOutcomeUnknown(err))
	})

	t.Run("marks post-DoAppend fenced as outcome unknown", func(t *testing.T) {
		mw := mock_wal.NewMockWAL(t)
		mw.EXPECT().Unavailable().Return(make(chan struct{})).Maybe()
		mw.EXPECT().IsAvailable().Return(true).Maybe()
		mw.EXPECT().Close().Return().Maybe()
		fenced := status.NewChannelFenced("test")
		mw.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, fenced).Once()

		localProd := newLocalCASProducerHandler(t, mw)
		rp := NewResumableProducer(func(context.Context, *handler.ProducerOptions) (handlerproducer.Producer, error) {
			return localProd, nil
		}, &ProducerOptions{PChannel: "test"})
		t.Cleanup(rp.Close)

		_, err := rp.produceInternal(t.Context(), producerCASUpsert(t))
		require.True(t, status.IsAppendOutcomeUnknown(err))
		require.ErrorIs(t, err, fenced)
	})
}

func TestResumableProducerMarksOutcomeUnknownOnSplitFenceAfterUncertainAttempt(t *testing.T) {
	autocommitInsert := func() message.MutableMessage {
		return message.NewInsertMessageBuilderV2().
			WithVChannel("s").
			WithHeader(&message.InsertMessageHeaderV2{}).
			WithBody(&message.InsertMessageBody{}).
			MustBuildMutable()
	}
	commitTxnMsg := func() message.MutableMessage {
		return message.NewCommitTxnMessageBuilderV2().
			WithVChannel("s").
			WithHeader(&message.CommitTxnMessageHeader{BodyCnt: 2}).
			WithBody(&message.CommitTxnMessageBody{}).
			MustBuildMutable().
			WithTxnContext(message.TxnContext{TxnID: 99})
	}
	beginTxnMsg := func() message.MutableMessage {
		return message.NewBeginTxnMessageBuilderV2().
			WithVChannel("s").
			WithHeader(&message.BeginTxnMessageHeader{}).
			WithBody(&message.BeginTxnMessageBody{}).
			MustBuildMutable()
	}
	txnBodyMsg := func() message.MutableMessage {
		return autocommitInsert().WithTxnContext(message.TxnContext{TxnID: 99})
	}

	for _, refusal := range []error{status.NewShardFenced("s"), status.NewRoutingStale("s")} {
		t.Run("uncertain autocommit or commitTxn then "+refusal.Error(), func(t *testing.T) {
			for _, msg := range []message.MutableMessage{autocommitInsert(), commitTxnMsg()} {
				p := mock_producer.NewMockProducer(t)
				first := p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, io.ErrUnexpectedEOF).Once()
				p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, refusal).Once().NotBefore(first)
				_, err := casTestProducer(t, p).produceInternal(t.Context(), msg)
				require.True(t, errors.Is(err, errs.ErrUnrecoverable))
				require.ErrorIs(t, err, refusal)
				require.True(t, status.IsAppendOutcomeUnknown(err), "msgType=%v err=%v", msg.MessageType(), err)
			}
		})

		t.Run("pre-persistence failure then "+refusal.Error()+" stays clean split refusal", func(t *testing.T) {
			for _, preErr := range []error{
				status.MarkAppendNotSubmitted(io.ErrUnexpectedEOF),
				status.NewRateLimitRejected("backpressure"),
				status.NewChannelNotExist("p0"),
				status.NewUnmatchedChannelTerm("p0", 1, 2),
			} {
				p := mock_producer.NewMockProducer(t)
				first := p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, preErr).Once()
				p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, refusal).Once().NotBefore(first)
				_, err := casTestProducer(t, p).produceInternal(t.Context(), autocommitInsert())
				require.True(t, errors.Is(err, errs.ErrUnrecoverable))
				require.ErrorIs(t, err, refusal)
				require.False(t, status.IsAppendOutcomeUnknown(err), "preErr=%v err=%v", preErr, err)
			}
		})

		t.Run("uncommitted beginTxn or txnBody then "+refusal.Error()+" stays clean split refusal", func(t *testing.T) {
			for _, msg := range []message.MutableMessage{beginTxnMsg(), txnBodyMsg()} {
				p := mock_producer.NewMockProducer(t)
				first := p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, io.ErrUnexpectedEOF).Once()
				p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, refusal).Once().NotBefore(first)
				_, err := casTestProducer(t, p).produceInternal(t.Context(), msg)
				require.True(t, errors.Is(err, errs.ErrUnrecoverable))
				require.ErrorIs(t, err, refusal)
				require.False(t, status.IsAppendOutcomeUnknown(err), "msgType=%v err=%v", msg.MessageType(), err)
			}
		})
	}
}
