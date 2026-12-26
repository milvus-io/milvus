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
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/pkg/v3/mocks/streaming/util/mock_message"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/ratelimit"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestProduceRateLimiter(t *testing.T) {
	rl := newProduceRateLimiter("test-channel")

	t.Run("InitialState", func(t *testing.T) {
		assert.Equal(t, rate.Limit(rate.Inf), rl.limiter.Limit())
		assert.Equal(t, "test-channel", rl.channel)
		assert.Equal(t, streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_NORMAL, rl.state.State)
	})

	t.Run("UpdateRateLimitState_Slowdown", func(t *testing.T) {
		state := ratelimit.RateLimitState{
			State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN,
			Rate:  1024 * 1024,
		}
		rl.UpdateRateLimitState(state)
		assert.Equal(t, rate.Limit(1024*1024), rl.limiter.Limit())
		assert.Equal(t, getDefaultBurst(), rl.limiter.Burst())
		assert.Equal(t, state, rl.state)
	})

	t.Run("UpdateRateLimitState_Reject", func(t *testing.T) {
		state := ratelimit.RateLimitState{
			State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_REJECT,
			Rate:  0,
		}
		rl.UpdateRateLimitState(state)
		assert.Equal(t, rate.Limit(0), rl.limiter.Limit())
		assert.Equal(t, 0, rl.limiter.Burst())
		assert.Equal(t, state, rl.state)
	})

	t.Run("UpdateRateLimitState_Normal", func(t *testing.T) {
		state := ratelimit.RateLimitState{
			State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_NORMAL,
			Rate:  0,
		}
		rl.UpdateRateLimitState(state)
		assert.Equal(t, rate.Limit(rate.Inf), rl.limiter.Limit())
		assert.Equal(t, getDefaultBurst(), rl.limiter.Burst())
		assert.Equal(t, state, rl.state)
	})

	t.Run("RequestReservation", func(t *testing.T) {
		rl.UpdateRateLimitState(ratelimit.RateLimitState{
			State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN,
			Rate:  100,
		})

		msg := mock_message.NewMockMutableMessage(t)
		msg.EXPECT().EstimateSize().Return(50)

		res, err := rl.RequestReservation(context.Background(), msg)
		assert.NoError(t, err)
		assert.NotNil(t, res)
		assert.True(t, res.OK())
	})

	t.Run("WaitUntilAvailable", func(t *testing.T) {
		rl.UpdateRateLimitState(ratelimit.RateLimitState{
			State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_REJECT,
			Rate:  0,
		})

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		errCh := make(chan error, 1)
		go func() {
			errCh <- rl.WaitUntilAvailable(ctx)
		}()

		// Wait a bit, then change state to Normal
		time.Sleep(50 * time.Millisecond)
		rl.UpdateRateLimitState(ratelimit.RateLimitState{
			State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_NORMAL,
			Rate:  0,
		})

		err := <-errCh
		assert.NoError(t, err)
	})

	t.Run("WaitUntilAvailable_ContextCanceled", func(t *testing.T) {
		rl.UpdateRateLimitState(ratelimit.RateLimitState{
			State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_REJECT,
			Rate:  0,
		})

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := rl.WaitUntilAvailable(ctx)
		assert.Error(t, err)
		assert.Equal(t, context.Canceled, err)
	})

	t.Run("UpdateRateLimitState_SameState", func(t *testing.T) {
		state := ratelimit.RateLimitState{
			State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN,
			Rate:  1024 * 1024,
		}
		rl.UpdateRateLimitState(state)

		// This should be a no-op, but we can't easily verify it other than it not panicking
		rl.UpdateRateLimitState(state)
		assert.Equal(t, state, rl.state)
	})

	t.Run("RequestReservation_MultipleMessages", func(t *testing.T) {
		rl.UpdateRateLimitState(ratelimit.RateLimitState{
			State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN,
			Rate:  1000,
		})

		msg1 := mock_message.NewMockMutableMessage(t)
		msg1.EXPECT().EstimateSize().Return(50)
		msg2 := mock_message.NewMockMutableMessage(t)
		msg2.EXPECT().EstimateSize().Return(50)

		res, err := rl.RequestReservation(context.Background(), msg1, msg2)
		assert.NoError(t, err)
		assert.NotNil(t, res)
		assert.True(t, res.OK())
	})

	t.Run("RequestReservation_RateLimit_ErrSlowDown", func(t *testing.T) {
		rl.limiter.SetLimit(0)
		rl.limiter.SetBurst(0)

		msg := mock_message.NewMockMutableMessage(t)
		msg.EXPECT().EstimateSize().Return(100)

		res, err := rl.RequestReservation(context.Background(), msg)
		assert.Error(t, err)
		assert.Nil(t, res)
		assert.ErrorIs(t, err, merr.ErrServiceRateLimit)
	})
}

func TestProduceReservationAcrossBursts(t *testing.T) {
	const mib = 1 << 20
	require.Equal(t, 20*mib, getDefaultBurst())
	for _, size := range []int{35, 64} {
		t.Run(fmt.Sprintf("%dMiB", size), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rl := newProduceRateLimiter(t.Name())
				msg := createRealInsertMessage(t, "test-v")
				patch := mockey.Mock(mockey.GetMethod(msg, "EstimateSize")).Return(size * mib).Build()
				defer patch.UnPatch()
				start := time.Now()
				r, err := rl.RequestReservation(t.Context(), msg)
				require.NoError(t, err)
				require.Len(t, r.reservations, 1)
				require.Zero(t, r.DelayFrom(start))

				rl.UpdateRateLimitState(ratelimit.RateLimitState{
					State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN, Rate: 4 * mib,
				})
				r, err = rl.RequestReservation(t.Context(), msg)
				require.NoError(t, err)
				require.True(t, r.OK())
				require.Len(t, r.reservations, (size+19)/20)
				want := time.Duration(size-20) * time.Second / 4
				require.Equal(t, want, r.DelayFrom(start))
				require.NoError(t, waitForReservation(t.Context(), rl.channel, r.DelayFrom(start)))
				require.Equal(t, want, time.Since(start))

				// The first batch drained the bucket. Every chunk of the next
				// reservation is in the future and can be refunded.
				r, err = rl.RequestReservation(t.Context(), msg)
				require.NoError(t, err)
				require.Equal(t, time.Duration(size)*time.Second/4, r.DelayFrom(time.Now()))
				r.Cancel()
				require.Zero(t, rl.limiter.Tokens())
				r.Cancel()
				require.Zero(t, rl.limiter.Tokens())
			})
		})
	}
}

func TestProduceReservationAdmission(t *testing.T) {
	rl := newProduceRateLimiter(t.Name())
	empty := message.NewMutableMessageBeforeAppend(nil, nil)
	msg := message.NewMutableMessageBeforeAppend([]byte("data"), nil)
	rl.UpdateRateLimitState(ratelimit.RateLimitState{State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_REJECT})
	for _, m := range []message.MutableMessage{empty, msg} {
		r, err := rl.RequestReservation(t.Context(), m)
		require.Nil(t, r)
		require.ErrorIs(t, err, merr.ErrServiceRateLimit)
		require.ErrorContains(t, err, "wal rate limit rejected on pchannel "+rl.channel)
		require.ErrorContains(t, err, fmt.Sprintf("state=WAL_RATE_LIMIT_STATE_REJECT, msgSize=%d", m.EstimateSize()))
	}

	for _, tc := range []struct {
		rate  int64
		burst int
		msg   message.MutableMessage
	}{
		{0, 4, empty}, {-1, 4, msg}, {1, 0, msg}, {1, -1, empty},
	} {
		rl.UpdateRateLimitState(ratelimit.RateLimitState{
			State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN, Rate: tc.rate,
		})
		rl.limiter.SetBurst(tc.burst)
		r, err := rl.RequestReservation(t.Context(), tc.msg)
		require.Nil(t, r)
		require.ErrorIs(t, err, merr.ErrServiceRateLimit)
		require.ErrorContains(t, err, fmt.Sprintf("state=WAL_RATE_LIMIT_STATE_SLOWDOWN, rate=%d, burst=%d, msgSize=%d", tc.rate, tc.burst, tc.msg.EstimateSize()))
	}
	rl.limiter.SetBurst(0)
	r, err := rl.RequestReservation(t.Context(), empty)
	require.NoError(t, err)
	require.Len(t, r.reservations, 1)
	require.True(t, r.OK())
}

func TestProduceReservationRollback(t *testing.T) {
	rl := newProduceRateLimiter(t.Name())
	rl.limiter = rate.NewLimiter(1, 2)
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		require.True(t, rl.limiter.AllowN(now, 2))
		first := rl.limiter.ReserveN(now, 2)
		failed := rl.limiter.ReserveN(now, 3)
		require.False(t, testReservation(failed).OK())
		patch := mockey.Mock((*rate.Limiter).ReserveN).Return(mockey.Sequence(first).Then(failed)).Build()
		defer patch.UnPatch()
		r, err := rl.RequestReservation(t.Context(), message.NewMutableMessageBeforeAppend([]byte("data"), nil))
		require.Nil(t, r)
		require.ErrorIs(t, err, merr.ErrServiceRateLimit)
		require.ErrorContains(t, err, "wal rate limit exceeded")
		require.Zero(t, rl.limiter.Tokens())
	})
}

func TestProduceRateLimiter_ConcurrentUpdates(t *testing.T) {
	rl := newProduceRateLimiter("test-channel-concurrent")

	// Test concurrent state updates don't cause race conditions
	t.Run("ConcurrentStateUpdates", func(t *testing.T) {
		var wg sync.WaitGroup
		states := []ratelimit.RateLimitState{
			{State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_NORMAL, Rate: 0},
			{State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN, Rate: 1024},
			{State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_REJECT, Rate: 0},
		}

		// Start multiple goroutines updating state concurrently
		for i := range 5 {
			wg.Go(func() {
				for j := 0; j < 100; j++ {
					state := states[(i+j)%len(states)]
					rl.UpdateRateLimitState(state)
				}
			})
			wg.Go(func() {
				msg := createRealInsertMessage(t, "test-v")
				for range 100 {
					r, err := rl.RequestReservation(t.Context(), msg)
					if err != nil {
						assert.ErrorIs(t, err, merr.ErrServiceRateLimit)
						assert.ErrorContains(t, err, "state=WAL_RATE_LIMIT_STATE_REJECT")
						continue
					}
					assert.True(t, r.OK())
					r.Cancel()
				}
			})
		}

		// Also start a goroutine that waits for available
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			_ = rl.WaitUntilAvailable(ctx)
		})
		wg.Wait()
	})
}

func TestProduceRateLimiter_RapidStateChanges(t *testing.T) {
	rl := newProduceRateLimiter("test-channel-rapid")

	// Rapidly change states and verify the final state is correct
	for i := 0; i < 100; i++ {
		state := ratelimit.RateLimitState{
			State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN,
			Rate:  int64(i * 100),
		}
		rl.UpdateRateLimitState(state)
	}

	// Final state should have Rate = 9900
	assert.Equal(t, int64(9900), rl.state.Rate)
	assert.Equal(t, streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN, rl.state.State)
}

func TestProduceRateLimiter_WaitUntilAvailable_MultipleBroadcasts(t *testing.T) {
	rl := newProduceRateLimiter("test-channel-broadcast")

	// Set initial state to REJECT
	rl.UpdateRateLimitState(ratelimit.RateLimitState{
		State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_REJECT,
		Rate:  0,
	})

	// Start multiple waiters
	const numWaiters = 5
	errChs := make([]chan error, numWaiters)
	for i := 0; i < numWaiters; i++ {
		errChs[i] = make(chan error, 1)
		go func(ch chan error) {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			ch <- rl.WaitUntilAvailable(ctx)
		}(errChs[i])
	}

	// Wait a bit, then change state to Normal - this should wake up all waiters
	time.Sleep(50 * time.Millisecond)
	rl.UpdateRateLimitState(ratelimit.RateLimitState{
		State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_NORMAL,
		Rate:  0,
	})

	// All waiters should complete without error
	for i := 0; i < numWaiters; i++ {
		err := <-errChs[i]
		assert.NoError(t, err, "waiter %d should complete without error", i)
	}
}

func TestProduceRateLimiter_WaitUntilAvailable_StateTransitions(t *testing.T) {
	rl := newProduceRateLimiter("test-channel-transitions")

	t.Run("RejectToSlowdown", func(t *testing.T) {
		rl.UpdateRateLimitState(ratelimit.RateLimitState{
			State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_REJECT,
			Rate:  0,
		})

		errCh := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			errCh <- rl.WaitUntilAvailable(ctx)
		}()

		time.Sleep(50 * time.Millisecond)
		// Transition to SLOWDOWN should also wake up waiters
		rl.UpdateRateLimitState(ratelimit.RateLimitState{
			State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN,
			Rate:  1024,
		})

		err := <-errCh
		assert.NoError(t, err)
	})

	t.Run("AlreadyNormal", func(t *testing.T) {
		rl.UpdateRateLimitState(ratelimit.RateLimitState{
			State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_NORMAL,
			Rate:  0,
		})

		// Should return immediately
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		err := rl.WaitUntilAvailable(ctx)
		assert.NoError(t, err)
	})

	t.Run("AlreadySlowdown", func(t *testing.T) {
		rl.UpdateRateLimitState(ratelimit.RateLimitState{
			State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN,
			Rate:  1024,
		})

		// Should return immediately (not REJECT state)
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		err := rl.WaitUntilAvailable(ctx)
		assert.NoError(t, err)
	})
}
