package producer

import (
	"context"
	"io"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mocks/proto/mock_streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/mocks/streaming/util/mock_ratelimit"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/ratelimit"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestProducer(t *testing.T) {
	c := mock_streamingpb.NewMockStreamingNodeHandlerServiceClient(t)
	cc := mock_streamingpb.NewMockStreamingNodeHandlerService_ProduceClient(t)
	recvCh := make(chan *streamingpb.ProduceResponse, 10)
	cc.EXPECT().Recv().RunAndReturn(func() (*streamingpb.ProduceResponse, error) {
		msg, ok := <-recvCh
		if !ok {
			return nil, io.EOF
		}
		return msg, nil
	})
	sendCh := make(chan struct{}, 5)
	cc.EXPECT().Send(mock.Anything).RunAndReturn(func(pr *streamingpb.ProduceRequest) error {
		sendCh <- struct{}{}
		return nil
	})
	c.EXPECT().Produce(mock.Anything, mock.Anything).Return(cc, nil)
	cc.EXPECT().CloseSend().RunAndReturn(func() error {
		recvCh <- &streamingpb.ProduceResponse{Response: &streamingpb.ProduceResponse_Close{}}
		close(recvCh)
		return nil
	})

	ctx := context.Background()
	opts := &ProducerOptions{
		Assignment: &types.PChannelInfoAssigned{
			Channel: types.PChannelInfo{Name: "test", Term: 1},
			Node:    types.StreamingNodeInfo{ServerID: 1, Address: "localhost"},
		},
	}

	recvCh <- &streamingpb.ProduceResponse{
		Response: &streamingpb.ProduceResponse_Create{
			Create: &streamingpb.CreateProducerResponse{},
		},
	}
	producer, err := CreateProducer(ctx, opts, c)
	assert.NoError(t, err)
	assert.NotNil(t, producer)
	ch := make(chan struct{})
	go func() {
		msg := message.CreateTestEmptyInsertMesage(1, nil)
		msgID, err := producer.Append(ctx, msg)
		assert.Error(t, err)
		assert.Nil(t, msgID)

		msg = message.CreateTestEmptyInsertMesage(1, nil)
		msgID, err = producer.Append(ctx, msg)
		assert.NoError(t, err)
		assert.NotNil(t, msgID)

		msg = message.CreateTestEmptyInsertMesage(1, nil)
		_, err = producer.Append(ctx, msg)
		assert.True(t, status.AsStreamingError(err).IsRateLimitRejected())
		close(ch)
	}()
	<-sendCh
	recvCh <- &streamingpb.ProduceResponse{
		Response: &streamingpb.ProduceResponse_Produce{
			Produce: &streamingpb.ProduceMessageResponse{
				RequestId: 1,
				Response: &streamingpb.ProduceMessageResponse_Error{
					Error: &streamingpb.StreamingError{Code: 1},
				},
			},
		},
	}
	<-sendCh
	recvCh <- &streamingpb.ProduceResponse{
		Response: &streamingpb.ProduceResponse_Produce{
			Produce: &streamingpb.ProduceMessageResponse{
				RequestId: 2,
				Response: &streamingpb.ProduceMessageResponse_Result{
					Result: &streamingpb.ProduceMessageResponseResult{
						Id:              walimplstest.NewTestMessageID(1).IntoProto(),
						LastConfirmedId: walimplstest.NewTestMessageID(1).IntoProto(),
					},
				},
			},
		},
	}
	<-sendCh
	recvCh <- &streamingpb.ProduceResponse{
		Response: &streamingpb.ProduceResponse_Produce{
			Produce: &streamingpb.ProduceMessageResponse{
				RequestId: 3,
				Response: &streamingpb.ProduceMessageResponse_Error{
					Error: &streamingpb.StreamingError{
						Code: streamingpb.StreamingCode_STREAMING_CODE_RATE_LIMIT_REJECTED,
					},
				},
			},
		},
	}
	<-ch
	stateUpdateCh := make(chan struct{}, 1)
	ob := mock_ratelimit.NewMockRateLimitObserver(t)
	ob.EXPECT().UpdateRateLimitState(mock.Anything).Run(func(state ratelimit.RateLimitState) {
		assert.Equal(t, streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_REJECT, state.State)
		stateUpdateCh <- struct{}{}
	})
	producer.Register(ob)
	<-stateUpdateCh
	producer.Unregister(ob)

	// Register observer BEFORE sending the RateLimit response to avoid race condition.
	// The observer will first receive the current cached state (REJECT), then the new SLOWDOWN state.
	ob = mock_ratelimit.NewMockRateLimitObserver(t)
	slowdownReceived := make(chan struct{})
	ob.EXPECT().UpdateRateLimitState(mock.Anything).Run(func(state ratelimit.RateLimitState) {
		if state.State == streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN {
			assert.Equal(t, int64(1024*1024), state.Rate)
			close(slowdownReceived)
		}
	})
	producer.Register(ob)

	// Now send the RateLimit response
	recvCh <- &streamingpb.ProduceResponse{
		Response: &streamingpb.ProduceResponse_RateLimit{
			RateLimit: &streamingpb.ProduceRateLimitResponse{
				State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN,
				Rate:  1024 * 1024,
			},
		},
	}
	<-slowdownReceived

	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	msg := message.CreateTestEmptyInsertMesage(1, nil)
	_, err = producer.Append(ctx, msg)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.True(t, producer.IsAvailable())
	producer.Close()
	assert.False(t, producer.IsAvailable())
}

func TestProducerAppendCarriesServerNotSubmitted(t *testing.T) {
	for _, tc := range []struct {
		name         string
		notSubmitted bool
	}{
		{"marked by the server", true},
		{"unmarked, as from an older server", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := mock_streamingpb.NewMockStreamingNodeHandlerServiceClient(t)
			cc := mock_streamingpb.NewMockStreamingNodeHandlerService_ProduceClient(t)
			recvCh := make(chan *streamingpb.ProduceResponse, 10)
			cc.EXPECT().Recv().RunAndReturn(func() (*streamingpb.ProduceResponse, error) {
				msg, ok := <-recvCh
				if !ok {
					return nil, io.EOF
				}
				return msg, nil
			})
			sendCh := make(chan struct{}, 5)
			cc.EXPECT().Send(mock.Anything).RunAndReturn(func(*streamingpb.ProduceRequest) error {
				sendCh <- struct{}{}
				return nil
			})
			c.EXPECT().Produce(mock.Anything, mock.Anything).Return(cc, nil)
			cc.EXPECT().CloseSend().RunAndReturn(func() error {
				recvCh <- &streamingpb.ProduceResponse{Response: &streamingpb.ProduceResponse_Close{}}
				close(recvCh)
				return nil
			})

			recvCh <- &streamingpb.ProduceResponse{
				Response: &streamingpb.ProduceResponse_Create{Create: &streamingpb.CreateProducerResponse{}},
			}
			producer, err := CreateProducer(context.Background(), &ProducerOptions{
				Assignment: &types.PChannelInfoAssigned{
					Channel: types.PChannelInfo{Name: "test", Term: 1},
					Node:    types.StreamingNodeInfo{ServerID: 1, Address: "localhost"},
				},
			}, c)
			require.NoError(t, err)

			errCh := make(chan error, 1)
			go func() {
				_, err := producer.Append(context.Background(), message.CreateTestEmptyInsertMesage(1, nil))
				errCh <- err
			}()
			<-sendCh
			recvCh <- &streamingpb.ProduceResponse{
				Response: &streamingpb.ProduceResponse_Produce{
					Produce: &streamingpb.ProduceMessageResponse{
						RequestId: 1,
						Response: &streamingpb.ProduceMessageResponse_Error{
							Error: &streamingpb.StreamingError{
								Code:               streamingpb.StreamingCode_STREAMING_CODE_ON_SHUTDOWN,
								Cause:              "wal is on shutdown",
								AppendNotSubmitted: tc.notSubmitted,
							},
						},
					},
				},
			}
			err = <-errCh
			require.True(t, status.AsStreamingError(err).IsOnShutdown())
			require.Equal(t, tc.notSubmitted, status.IsAppendNotSubmitted(err))
			// Either way the producer stops taking writes, so the caller moves on.
			require.False(t, producer.IsAvailable())
			producer.Close()
		})
	}
}

func TestProducerAppendOverwritesTraceContextDuringSerialization(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	)
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	defer otel.SetTracerProvider(prev)

	c := mock_streamingpb.NewMockStreamingNodeHandlerServiceClient(t)
	cc := mock_streamingpb.NewMockStreamingNodeHandlerService_ProduceClient(t)
	recvCh := make(chan *streamingpb.ProduceResponse, 10)
	cc.EXPECT().Recv().RunAndReturn(func() (*streamingpb.ProduceResponse, error) {
		msg, ok := <-recvCh
		if !ok {
			return nil, io.EOF
		}
		return msg, nil
	})
	sendCh := make(chan *streamingpb.ProduceRequest, 1)
	cc.EXPECT().Send(mock.Anything).RunAndReturn(func(pr *streamingpb.ProduceRequest) error {
		sendCh <- pr
		return nil
	})
	c.EXPECT().Produce(mock.Anything, mock.Anything).Return(cc, nil)
	cc.EXPECT().CloseSend().RunAndReturn(func() error {
		recvCh <- &streamingpb.ProduceResponse{Response: &streamingpb.ProduceResponse_Close{}}
		close(recvCh)
		return nil
	})

	opts := &ProducerOptions{
		Assignment: &types.PChannelInfoAssigned{
			Channel: types.PChannelInfo{Name: "test", Term: 1},
			Node:    types.StreamingNodeInfo{ServerID: 1, Address: "localhost"},
		},
	}

	recvCh <- &streamingpb.ProduceResponse{
		Response: &streamingpb.ProduceResponse_Create{
			Create: &streamingpb.CreateProducerResponse{},
		},
	}
	producer, err := CreateProducer(context.Background(), opts, c)
	require.NoError(t, err)

	sourceCtx, sourceSpan := otel.Tracer("test").Start(context.Background(), "source")
	sourceSpan.End()
	distCtx, distSpan := otel.Tracer("test").Start(sourceCtx, message.SpanNameWALDistAppend)
	distSC := trace.SpanContextFromContext(distCtx)

	msg := message.CreateTestEmptyInsertMesage(1, nil)
	message.InjectTraceContext(sourceCtx, msg)
	appendDone := make(chan struct{})
	go func() {
		defer close(appendDone)
		result, err := producer.Append(distCtx, msg)
		assert.NoError(t, err)
		assert.NotNil(t, result)
	}()

	req := <-sendCh
	serializedMsg := req.GetProduce().GetMessage()
	serializedImmutable := message.NewImmutableMesasge(
		walimplstest.NewTestMessageID(1),
		serializedMsg.GetPayload(),
		serializedMsg.GetProperties(),
	)
	serializedSC := trace.SpanContextFromContext(message.ExtractTraceContext(context.Background(), serializedImmutable))
	assert.Equal(t, distSC.TraceID(), serializedSC.TraceID())
	assert.Equal(t, distSC.SpanID(), serializedSC.SpanID())

	recvCh <- &streamingpb.ProduceResponse{
		Response: &streamingpb.ProduceResponse_Produce{
			Produce: &streamingpb.ProduceMessageResponse{
				RequestId: req.GetProduce().GetRequestId(),
				Response: &streamingpb.ProduceMessageResponse_Result{
					Result: &streamingpb.ProduceMessageResponseResult{
						Id:              walimplstest.NewTestMessageID(1).IntoProto(),
						LastConfirmedId: walimplstest.NewTestMessageID(1).IntoProto(),
					},
				},
			},
		},
	}
	<-appendDone
	distSpan.End()
	producer.Close()
}

func TestProducerAppendCancelAfterHandoffDoesNotRaceProperties(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	)
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	defer otel.SetTracerProvider(prev)

	c := mock_streamingpb.NewMockStreamingNodeHandlerServiceClient(t)
	cc := mock_streamingpb.NewMockStreamingNodeHandlerService_ProduceClient(t)
	recvCh := make(chan *streamingpb.ProduceResponse, 10)
	cc.EXPECT().Recv().RunAndReturn(func() (*streamingpb.ProduceResponse, error) {
		msg, ok := <-recvCh
		if !ok {
			return nil, io.EOF
		}
		return msg, nil
	})
	sendEntered := make(chan struct{})
	releaseSend := make(chan struct{})
	sentSCCh := make(chan trace.SpanContext, 1)
	sentCollectionIDCh := make(chan int64, 1)
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releaseSend) })
	}
	cc.EXPECT().Send(mock.Anything).RunAndReturn(func(pr *streamingpb.ProduceRequest) error {
		if pr.GetProduce() == nil {
			return nil
		}
		close(sendEntered)
		// Concurrently read the serialized properties map and framed payload
		// bytes while the caller mutates its own msg after cancellation, then
		// report the transmitted trace context and header.
		for {
			for k, v := range pr.GetProduce().GetMessage().GetProperties() {
				_ = k + v
			}
			for _, b := range pr.GetProduce().GetMessage().GetPayload() {
				_ = b
			}
			select {
			case <-releaseSend:
				serializedMsg := pr.GetProduce().GetMessage()
				serializedImmutable := message.NewImmutableMesasge(
					walimplstest.NewTestMessageID(1),
					serializedMsg.GetPayload(),
					serializedMsg.GetProperties(),
				)
				sentSCCh <- trace.SpanContextFromContext(message.ExtractTraceContext(context.Background(), serializedImmutable))
				sentCollectionIDCh <- message.MustAsImmutableUpsertMessageV2(serializedImmutable).Header().GetCollectionId()
				return nil
			default:
				runtime.Gosched()
			}
		}
	})
	c.EXPECT().Produce(mock.Anything, mock.Anything).Return(cc, nil)
	cc.EXPECT().CloseSend().RunAndReturn(func() error {
		recvCh <- &streamingpb.ProduceResponse{Response: &streamingpb.ProduceResponse_Close{}}
		close(recvCh)
		return nil
	})

	opts := &ProducerOptions{
		Assignment: &types.PChannelInfoAssigned{
			Channel: types.PChannelInfo{Name: "test", Term: 1},
			Node:    types.StreamingNodeInfo{ServerID: 1, Address: "localhost"},
		},
	}
	recvCh <- &streamingpb.ProduceResponse{
		Response: &streamingpb.ProduceResponse_Create{
			Create: &streamingpb.CreateProducerResponse{},
		},
	}
	p, err := CreateProducer(context.Background(), opts, c)
	require.NoError(t, err)
	defer p.Close()
	// Registered after defer p.Close() so LIFO unblocks sendLoop before Close waits.
	defer release()

	baseCtx, cancel := context.WithCancel(context.Background())
	distCtx, distSpan := otel.Tracer("test").Start(baseCtx, message.SpanNameWALDistAppend)
	defer distSpan.End()
	distSC := trace.SpanContextFromContext(distCtx)

	msg := message.NewUpsertMessageBuilderV2().
		WithVChannel("test-v").
		WithHeader(&message.UpsertMessageHeader{CollectionId: 1}).
		WithBody(&message.UpsertMessageBody{}).
		MustBuildMutable()
	// Pre-materialize wirePayload on the caller's message so an unshared
	// IntoMessageProto snapshot would race with an in-place OverwriteHeader.
	_ = msg.IntoMessageProto()

	appendErrCh := make(chan error, 1)
	go func() {
		_, err := p.Append(distCtx, msg)
		appendErrCh <- err
	}()

	<-sendEntered
	cancel()
	appendErr := <-appendErrCh
	require.ErrorIs(t, appendErr, context.Canceled)
	require.False(t, status.IsAppendNotSubmitted(appendErr))

	// Concurrently read and mutate caller's msg properties and framed header
	// (as Proxy response handling or retry does) while sendLoop is still
	// marshaling its own copy.
	require.Equal(t, "test-v", msg.VChannel())
	require.Equal(t, message.MessageTypeUpsert, msg.MessageType())
	otherCtx, otherSpan := otel.Tracer("test").Start(context.Background(), "caller-after-cancel")
	otherSC := trace.SpanContextFromContext(otherCtx)
	message.OverwriteTraceContext(otherCtx, msg)
	message.MustAsMutableUpsertMessageV2(msg).OverwriteHeader(&message.UpsertMessageHeader{CollectionId: 99})
	otherSpan.End()

	release()
	sentSC := <-sentSCCh
	require.Equal(t, distSC.TraceID(), sentSC.TraceID())
	require.Equal(t, distSC.SpanID(), sentSC.SpanID())
	require.NotEqual(t, otherSC.TraceID(), sentSC.TraceID())
	require.EqualValues(t, 1, <-sentCollectionIDCh)
}

func TestProducerAppendMarksPreSubmissionFailures(t *testing.T) {
	newBareProducer := func() *producerImpl {
		return &producerImpl{
			assignment: types.PChannelInfoAssigned{
				Channel: types.PChannelInfo{Name: "test", Term: 1},
			},
			lifetime:   typeutil.NewLifetime(),
			isFenced:   atomic.NewBool(false),
			available:  lifetime.NewSafeChan(),
			requestCh:  make(chan *produceRequest),
			sendExitCh: make(chan struct{}),
			recvExitCh: make(chan struct{}),
		}
	}
	msg := message.CreateTestEmptyInsertMesage(1, nil)

	t.Run("shutdown", func(t *testing.T) {
		p := newBareProducer()
		p.lifetime.SetState(typeutil.LifetimeStateStopped)
		_, err := p.Append(context.Background(), msg)
		require.True(t, status.IsAppendNotSubmitted(err))
		require.True(t, status.AsStreamingError(err).IsOnShutdown())
	})

	t.Run("fenced", func(t *testing.T) {
		p := newBareProducer()
		p.isFenced.Store(true)
		_, err := p.Append(context.Background(), msg)
		require.True(t, status.IsAppendNotSubmitted(err))
		require.True(t, status.AsStreamingError(err).IsFenced())
	})

	t.Run("already canceled", func(t *testing.T) {
		p := newBareProducer()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := p.Append(ctx, msg)
		require.True(t, status.IsAppendNotSubmitted(err))
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("canceled before enqueue", func(t *testing.T) {
		p := newBareProducer()
		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, err := p.Append(ctx, msg)
			errCh <- err
		}()
		cancel()
		err := <-errCh
		require.True(t, status.IsAppendNotSubmitted(err))
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("send arm closed", func(t *testing.T) {
		p := newBareProducer()
		close(p.sendExitCh)
		_, err := p.Append(context.Background(), msg)
		require.True(t, status.IsAppendNotSubmitted(err))
		require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_INNER, status.AsStreamingError(err).Code)
	})

	t.Run("recv arm closed", func(t *testing.T) {
		p := newBareProducer()
		close(p.recvExitCh)
		_, err := p.Append(context.Background(), msg)
		require.True(t, status.IsAppendNotSubmitted(err))
		require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_INNER, status.AsStreamingError(err).Code)
	})
}
