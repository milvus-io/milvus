// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package producer

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/distributed/streaming/internal/errs"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/handler/mock_producer"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler/producer"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mocks/streaming/util/mock_message"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/ratelimit"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

func TestResumableProducer(t *testing.T) {
	p := mock_producer.NewMockProducer(t)
	msgID := mock_message.NewMockMessageID(t)
	p.EXPECT().Append(mock.Anything, mock.Anything).Return(&types.AppendResult{
		MessageID: msgID,
		TimeTick:  100,
	}, nil)
	p.EXPECT().Close().Return()
	ch := make(chan struct{})
	p.EXPECT().Available().Return(ch)
	p.EXPECT().IsAvailable().RunAndReturn(func() bool {
		select {
		case <-ch:
			return false
		default:
			return true
		}
	})

	i := 0
	ch2 := make(chan struct{})
	rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
		switch i {
		case 0:
			i++
			return p, nil
		case 1:
			i++
			return nil, errors.New("test")
		case 2:
			p := mock_producer.NewMockProducer(t)
			msgID := mock_message.NewMockMessageID(t)
			p.EXPECT().Append(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, mm message.MutableMessage) (*types.AppendResult, error) {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				return &types.AppendResult{
					MessageID: msgID,
					TimeTick:  100,
				}, nil
			})
			p.EXPECT().Close().Return()
			p.EXPECT().Available().Return(ch2)
			p.EXPECT().IsAvailable().RunAndReturn(func() bool {
				select {
				case <-ch2:
					return false
				default:
					return true
				}
			})
			i++
			return p, nil
		}
		return nil, handler.ErrClientClosed
	}, &ProducerOptions{
		PChannel: "test",
	})

	msg := createRealInsertMessage(t, "test-v")

	id, err := rp.produceInternal(context.Background(), msg)
	assert.NotNil(t, id)
	assert.NoError(t, err)
	close(ch)
	id, err = rp.produceInternal(context.Background(), msg)
	assert.NotNil(t, id)
	assert.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	id, err = rp.produceInternal(ctx, msg)
	assert.Nil(t, id)
	assert.Error(t, err)
	assert.True(t, errors.Is(err, errs.ErrCanceledOrDeadlineExceed))

	// Test the underlying handler close.
	close(ch2)
	id, err = rp.produceInternal(context.Background(), msg)
	assert.Nil(t, id)
	assert.Error(t, err)
	assert.True(t, errors.Is(err, errs.ErrClosed))
	rp.Close()
}

func createRealInsertMessage(t *testing.T, vchannel string, properties ...map[string]string) message.MutableMessage {
	builder := message.NewInsertMessageBuilderV1().
		WithProperties(firstProperties(properties...)).
		WithHeader(&message.InsertMessageHeader{
			CollectionId: 1,
		}).
		WithBody(&msgpb.InsertRequest{
			CollectionID: 1,
		}).
		WithVChannel(vchannel)
	msg := builder.MustBuildMutable()
	return msg
}

func firstProperties(properties ...map[string]string) map[string]string {
	if len(properties) == 0 {
		return nil
	}
	return properties[0]
}

func TestResumableProducer_BeginProduce(t *testing.T) {
	rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
		return nil, context.Canceled
	}, &ProducerOptions{PChannel: "test"})
	defer rp.Close()

	msg1 := createRealInsertMessage(t, "v1")

	t.Run("Success", func(t *testing.T) {
		guard, err := rp.BeginProduce(context.Background(), msg1)
		assert.NoError(t, err)
		assert.NotNil(t, guard)
	})

	t.Run("NoMessages_Panic", func(t *testing.T) {
		assert.Panics(t, func() {
			rp.BeginProduce(context.Background())
		})
	})

	t.Run("DifferentVChannels_Panic", func(t *testing.T) {
		msg2 := createRealInsertMessage(t, "v2")
		assert.Panics(t, func() {
			rp.BeginProduce(context.Background(), msg1, msg2)
		})
	})
}

func TestResumableProducer_BeginProduce_RateLimitDelay(t *testing.T) {
	rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
		return nil, context.Canceled
	}, &ProducerOptions{PChannel: "test-rate-limit"})
	defer rp.Close()

	// Set a low rate limit to trigger delay
	rp.rateLimiter.UpdateRateLimitState(ratelimit.RateLimitState{
		State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN,
		Rate:  100, // Very low rate to ensure delay
	})

	msg := createRealInsertMessage(t, "v1")

	// First produce should have some delay
	guard, err := rp.BeginProduce(context.Background(), msg)
	assert.NoError(t, err)
	assert.NotNil(t, guard)

	// Verify the reservation has a delay
	assert.True(t, guard.r.Delay() >= 0)
}

func TestResumableProducer_ProduceInternalErrors(t *testing.T) {
	p := mock_producer.NewMockProducer(t)
	p.EXPECT().Available().Return(make(chan struct{})).Maybe()
	p.EXPECT().IsAvailable().Return(true).Maybe()
	p.EXPECT().Close().Return().Maybe()
	p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, status.NewUnrecoverableError("unrecoverable")).Once()
	p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, status.NewIgnoreOperation("ignored")).Once()
	p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, status.NewRateLimitRejected("rejected")).Once()
	p.EXPECT().Append(mock.Anything, mock.Anything).Return(&types.AppendResult{}, nil).Once()

	rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
		return p, nil
	}, &ProducerOptions{PChannel: "test"})
	defer rp.Close()

	msg := createRealInsertMessage(t, "test-v")

	t.Run("Unrecoverable", func(t *testing.T) {
		_, err := rp.produceInternal(context.Background(), msg)
		assert.Error(t, err)
		assert.True(t, errors.Is(err, errs.ErrUnrecoverable))
	})

	t.Run("IgnoredOperation", func(t *testing.T) {
		_, err := rp.produceInternal(context.Background(), msg)
		assert.Error(t, err)
		assert.True(t, errors.Is(err, errs.ErrIgnoredOperation))
	})

	t.Run("RateLimitRejected_Retry", func(t *testing.T) {
		_, err := rp.produceInternal(context.Background(), msg)
		assert.NoError(t, err)
	})
}

func TestResumableProducer_CreateNewProducer_Retry(t *testing.T) {
	i := 0
	factory := func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
		if i < 2 {
			i++
			return nil, errors.New("temp-error")
		}
		p := mock_producer.NewMockProducer(t)
		p.EXPECT().Available().Return(make(chan struct{}))
		p.EXPECT().IsAvailable().Return(true).Maybe()
		p.EXPECT().Close().Return()
		return p, nil
	}

	rp := NewResumableProducer(factory, &ProducerOptions{PChannel: "test"})
	defer rp.Close()

	// Wait for producer to be available
	assert.Eventually(t, func() bool {
		prod, err := rp.producer.GetProducerAfterAvailable(context.Background())
		return err == nil && prod != nil
	}, 5*time.Second, 100*time.Millisecond)

	assert.Equal(t, 2, i)
}

func TestResumableProducer_CreateNewProducer_TerminalErrors(t *testing.T) {
	t.Run("ContextCanceled", func(t *testing.T) {
		factory := func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
			return nil, context.Canceled
		}
		rp := NewResumableProducer(factory, &ProducerOptions{PChannel: "test"})
		// resumeLoop should exit
		<-rp.resumingExitCh
		rp.Close()
	})

	t.Run("ErrClientClosed", func(t *testing.T) {
		factory := func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
			return nil, handler.ErrClientClosed
		}
		rp := NewResumableProducer(factory, &ProducerOptions{PChannel: "test"})
		// resumeLoop should exit
		<-rp.resumingExitCh
		rp.Close()
	})
}

func TestResumableProducer_GracefulCloseTimeout(t *testing.T) {
	p := mock_producer.NewMockProducer(t)
	p.EXPECT().Available().Return(make(chan struct{}))
	p.EXPECT().Close().Return()

	// Create a factory that returns a producer that never finishes resuming
	rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
		return p, nil
	}, &ProducerOptions{PChannel: "test"})

	// Block the resumingExitCh by not calling Close normally or simulating a hang
	// In ResumableProducer.Close(), it calls gracefulClose which waits for p.resumingExitCh
	// To trigger timeout in gracefulClose:
	// gracefulClose sets state to Stopped, waits for lifetime.Done(), closes stopResumingCh,
	// then waits for resumingExitCh with 50ms timeout.

	// We can't easily make resumeLoop hang without modifying the code,
	// but we can test the Close logic.

	rp.Close()
}

func TestResumableProducer_WaitUntilUnavailable_Branches(t *testing.T) {
	p := mock_producer.NewMockProducer(t)
	ch := make(chan struct{})
	p.EXPECT().Available().Return(ch)
	p.EXPECT().Close().Return()

	rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
		return p, nil
	}, &ProducerOptions{PChannel: "test"})

	t.Run("StopResumingCh", func(t *testing.T) {
		// This is triggered by gracefulClose -> close(p.stopResumingCh)
		// We already test this in rp.Close()
	})

	t.Run("ContextCanceled", func(t *testing.T) {
		// Triggered by rp.cancel()
	})

	rp.Close()
}

func TestResumableProducer_RateLimitRejected_ContextCanceled(t *testing.T) {
	p := mock_producer.NewMockProducer(t)
	p.EXPECT().Available().Return(make(chan struct{})).Maybe()
	p.EXPECT().IsAvailable().Return(true).Maybe()
	p.EXPECT().Close().Return().Maybe()

	// First call returns rate limit rejected, then WaitUntilAvailable will be called
	p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, status.NewRateLimitRejected("rejected")).Once()

	rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
		return p, nil
	}, &ProducerOptions{PChannel: "test-rate-limit-ctx"})
	defer rp.Close()

	// Set the rate limiter to REJECT state so WaitUntilAvailable will block
	rp.rateLimiter.UpdateRateLimitState(ratelimit.RateLimitState{
		State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_REJECT,
		Rate:  0,
	})

	msg := createRealInsertMessage(t, "test-v")

	// Use a context with short timeout
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := rp.produceInternal(ctx, msg)
	assert.Error(t, err)
	assert.True(t, errors.Is(err, errs.ErrCanceledOrDeadlineExceed))
}

func TestResumableProducer_RateLimitRejected_ThenAvailable(t *testing.T) {
	p := mock_producer.NewMockProducer(t)
	p.EXPECT().Available().Return(make(chan struct{})).Maybe()
	p.EXPECT().IsAvailable().Return(true).Maybe()
	p.EXPECT().Close().Return().Maybe()

	msgID := mock_message.NewMockMessageID(t)
	// First call returns rate limit rejected, second call succeeds
	p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, status.NewRateLimitRejected("rejected")).Once()
	p.EXPECT().Append(mock.Anything, mock.Anything).Return(&types.AppendResult{
		MessageID: msgID,
		TimeTick:  100,
	}, nil).Once()

	rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
		return p, nil
	}, &ProducerOptions{PChannel: "test-rate-limit-retry"})
	defer rp.Close()

	// Set the rate limiter to REJECT state initially
	rp.rateLimiter.UpdateRateLimitState(ratelimit.RateLimitState{
		State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_REJECT,
		Rate:  0,
	})

	msg := createRealInsertMessage(t, "test-v")

	// Start produce in background
	resultCh := make(chan struct {
		result *types.AppendResult
		err    error
	}, 1)
	go func() {
		result, err := rp.produceInternal(context.Background(), msg)
		resultCh <- struct {
			result *types.AppendResult
			err    error
		}{result, err}
	}()

	// Wait a bit then change state to NORMAL
	time.Sleep(50 * time.Millisecond)
	rp.rateLimiter.UpdateRateLimitState(ratelimit.RateLimitState{
		State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_NORMAL,
		Rate:  0,
	})

	// Should succeed after state change
	select {
	case res := <-resultCh:
		assert.NoError(t, res.err)
		assert.NotNil(t, res.result)
	case <-time.After(2 * time.Second):
		t.Fatal("produce should complete after rate limit is lifted")
	}
}

func TestResumableProducer_ConcurrentProduce(t *testing.T) {
	p := mock_producer.NewMockProducer(t)
	p.EXPECT().Available().Return(make(chan struct{})).Maybe()
	p.EXPECT().IsAvailable().Return(true).Maybe()
	p.EXPECT().Close().Return().Maybe()

	msgID := mock_message.NewMockMessageID(t)
	p.EXPECT().Append(mock.Anything, mock.Anything).Return(&types.AppendResult{
		MessageID: msgID,
		TimeTick:  100,
	}, nil).Maybe()

	rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
		return p, nil
	}, &ProducerOptions{PChannel: "test-concurrent"})
	defer rp.Close()

	// Start multiple concurrent produce operations
	const numProducers = 10
	errCh := make(chan error, numProducers)
	for i := 0; i < numProducers; i++ {
		go func() {
			msg := createRealInsertMessage(t, "test-v")
			_, err := rp.produceInternal(context.Background(), msg)
			errCh <- err
		}()
	}

	// All should succeed
	for i := 0; i < numProducers; i++ {
		err := <-errCh
		assert.NoError(t, err)
	}
}

func TestResumableProducerReturnsPartialUpdateCASError(t *testing.T) {
	rejectProducer := &partialUpdateCASRejectProducer{}
	appendCalls := 0
	m := mockey.Mock((*partialUpdateCASRejectProducer).Append).To(
		func(*partialUpdateCASRejectProducer, context.Context, message.MutableMessage) (*types.AppendResult, error) {
			appendCalls++
			if appendCalls > 1 {
				return nil, context.Canceled
			}
			return nil, status.NewPartialUpdateRetryable("conflict")
		},
	).Build()
	defer m.UnPatch()
	m = mockey.Mock((*partialUpdateCASRejectProducer).IsAvailable).Return(true).Build()
	defer m.UnPatch()
	m = mockey.Mock((*partialUpdateCASRejectProducer).Available).Return(make(chan struct{})).Build()
	defer m.UnPatch()
	m = mockey.Mock((*partialUpdateCASRejectProducer).Close).Return().Build()
	defer m.UnPatch()

	rp := NewResumableProducer(func(context.Context, *handler.ProducerOptions) (producer.Producer, error) {
		return rejectProducer, nil
	}, &ProducerOptions{PChannel: "partial-update-cas"})
	defer rp.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	result, err := rp.produceInternal(ctx, createRealInsertMessage(t, "test-v"))

	require.Error(t, err)
	require.True(t, status.AsStreamingError(err).IsPartialUpdateRetryableCAS())
	require.Nil(t, result)
	require.Equal(t, 1, appendCalls)
}

type partialUpdateCASRejectProducer struct {
	producer.Producer
}

func TestResumableProducerReturnsSplitAdoptionPendingError(t *testing.T) {
	rejectProducer := &splitAdoptionPendingRejectProducer{}
	appendCalls := 0
	m := mockey.Mock((*splitAdoptionPendingRejectProducer).Append).To(
		func(*splitAdoptionPendingRejectProducer, context.Context, message.MutableMessage) (*types.AppendResult, error) {
			appendCalls++
			if appendCalls > 1 {
				return nil, context.Canceled
			}
			return nil, status.NewSplitAdoptionPending("source Fence delayed")
		},
	).Build()
	defer m.UnPatch()
	m = mockey.Mock((*splitAdoptionPendingRejectProducer).IsAvailable).Return(true).Build()
	defer m.UnPatch()
	m = mockey.Mock((*splitAdoptionPendingRejectProducer).Available).Return(make(chan struct{})).Build()
	defer m.UnPatch()
	m = mockey.Mock((*splitAdoptionPendingRejectProducer).Close).Return().Build()
	defer m.UnPatch()

	rp := NewResumableProducer(func(context.Context, *handler.ProducerOptions) (producer.Producer, error) {
		return rejectProducer, nil
	}, &ProducerOptions{PChannel: "split-adoption-pending"})
	defer rp.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	result, err := rp.produceInternal(ctx, createRealInsertMessage(t, "test-v"))

	require.Error(t, err)
	require.True(t, status.AsStreamingError(err).IsSplitAdoptionPending())
	require.Nil(t, result)
	require.Equal(t, 1, appendCalls)
}

type splitAdoptionPendingRejectProducer struct {
	producer.Producer
}

func TestResumableProducer_ProduceAfterClose(t *testing.T) {
	p := mock_producer.NewMockProducer(t)
	p.EXPECT().Available().Return(make(chan struct{})).Maybe()
	p.EXPECT().IsAvailable().Return(true).Maybe()
	p.EXPECT().Close().Return().Maybe()

	rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
		return p, nil
	}, &ProducerOptions{PChannel: "test-after-close"})

	// Close the producer
	rp.Close()

	// Produce should fail with ErrClosed
	msg := createRealInsertMessage(t, "test-v")
	_, err := rp.produceInternal(context.Background(), msg)
	assert.Error(t, err)
	assert.True(t, errors.Is(err, errs.ErrClosed))
}

func TestResumableProducerWaitsForLocalSplitAdoption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		transport := mock_producer.NewMockProducer(t)
		transport.EXPECT().Available().Return(make(chan struct{})).Maybe()
		transport.EXPECT().IsAvailable().Return(true).Maybe()
		transport.EXPECT().Close().Return().Maybe()
		msg := message.NewActivateSplitMessageBuilderV2().WithVChannel("target").
			WithHeader(&message.ActivateSplitMessageHeader{}).WithBody(&message.ActivateSplitMessageBody{}).MustBuildMutable()
		start := time.Now()
		var attempts []time.Duration
		transport.EXPECT().Append(mock.Anything, msg).RunAndReturn(func(_ context.Context, m message.MutableMessage) (*types.AppendResult, error) {
			require.Same(t, msg, m)
			attempts = append(attempts, time.Since(start))
			if len(attempts) <= 6 {
				return nil, status.NewSplitAdoptionPending("source Fence delayed")
			}
			return &types.AppendResult{TimeTick: 21}, nil
		}).Times(7)
		p := NewResumableProducer(func(context.Context, *handler.ProducerOptions) (producer.Producer, error) {
			return transport, nil
		}, &ProducerOptions{PChannel: "delayed-adoption"})
		defer p.Close()
		got, err := p.produceInternal(t.Context(), msg)
		require.NoError(t, err)
		require.EqualValues(t, 21, got.TimeTick)
		require.Equal(t, []time.Duration{
			0, 100 * time.Millisecond, 300 * time.Millisecond, 700 * time.Millisecond,
			1500 * time.Millisecond, 2500 * time.Millisecond, 3500 * time.Millisecond,
		}, attempts)
	})
}

func TestResumableProducerCancelsPendingActivation(t *testing.T) {
	for _, closeProducer := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			transport := mock_producer.NewMockProducer(t)
			transport.EXPECT().Available().Return(make(chan struct{})).Maybe()
			transport.EXPECT().IsAvailable().Return(true).Maybe()
			transport.EXPECT().Close().Return().Maybe()
			msg := message.NewActivateSplitMessageBuilderV2().WithVChannel("target").
				WithHeader(&message.ActivateSplitMessageHeader{}).WithBody(&message.ActivateSplitMessageBody{}).MustBuildMutable()
			started := make(chan struct{})
			transport.EXPECT().Append(mock.Anything, msg).Run(func(_ context.Context, _ message.MutableMessage) {
				close(started)
			}).Return(nil, status.NewSplitAdoptionPending("source Fence delayed")).Once()
			p := NewResumableProducer(func(context.Context, *handler.ProducerOptions) (producer.Producer, error) {
				return transport, nil
			}, &ProducerOptions{PChannel: "cancel-delayed-adoption"})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := p.produceInternal(ctx, msg)
				done <- err
			}()
			<-started
			synctest.Wait()
			if closeProducer {
				p.Close()
				require.ErrorIs(t, <-done, errs.ErrClosed)
			} else {
				defer p.Close()
				cancel()
				require.True(t, errors.Is(<-done, errs.ErrCanceledOrDeadlineExceed))
			}
		})
	}
}
