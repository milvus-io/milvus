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
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/ratelimit"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

// getDefaultBurst returns the default burst size from configuration.
func getDefaultBurst() int {
	return int(paramtable.Get().StreamingCfg.WALRateLimitDefaultBurst.GetAsSize())
}

// newProduceRateLimiter creates a new rate limiter.
func newProduceRateLimiter(channel string) *produceRateLimiter {
	defaultBurst := getDefaultBurst()
	return &produceRateLimiter{
		limiter: rate.NewLimiter(rate.Inf, defaultBurst),
		cond:    syncutil.NewContextCond(&sync.Mutex{}),
		state:   ratelimit.NewNormalRateLimitState(),
		channel: channel,
	}
}

// produceRateLimiter is an adaptive rate limiter that can adjust the rate limit based on the load.
type produceRateLimiter struct {
	limiter *rate.Limiter

	cond    *syncutil.ContextCond
	state   ratelimit.RateLimitState
	channel string
}

// produceReservation accounts for one batch, which may span several bursts.
type produceReservation struct {
	mu           sync.Locker
	reservations []*rate.Reservation
	canceled     bool
}

func (r *produceReservation) OK() bool {
	for _, part := range r.reservations {
		if !part.OK() {
			return false
		}
	}
	return true
}

func (r *produceReservation) DelayFrom(t time.Time) time.Duration {
	var delay time.Duration
	for _, part := range r.reservations {
		delay = max(delay, part.DelayFrom(t))
	}
	return delay
}

func (r *produceReservation) Cancel() {
	if r.mu != nil {
		r.mu.Lock()
		defer r.mu.Unlock()
	}
	if r.canceled {
		return
	}
	r.canceled = true
	r.cancelAt(time.Now())
}

// The caller holds the limiter lock. Cancel the newest chunk first so
// x/time/rate can move lastEvent back before refunding earlier chunks.
func (r *produceReservation) cancelAt(now time.Time) {
	for i := len(r.reservations) - 1; i >= 0; i-- {
		r.reservations[i].CancelAt(now)
	}
}

func estimateMessageBytes(msgs []message.MutableMessage) int {
	msgSize := 0
	for _, msg := range msgs {
		msgSize += msg.EstimateSize()
	}
	return msgSize
}

// RequestReservation reserves the entire batch against one rate and burst.
func (arl *produceRateLimiter) RequestReservation(ctx context.Context, msgs ...message.MutableMessage) (*produceReservation, error) {
	arl.cond.L.Lock()
	defer arl.cond.L.Unlock()

	msgSize := estimateMessageBytes(msgs)
	state := arl.state.State
	if state == streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_REJECT {
		return nil, merr.WrapErrServiceRateLimit(0, fmt.Sprintf(
			"wal rate limit rejected on pchannel %s (state=%s, msgSize=%d)", arl.channel, state.String(), msgSize))
	}

	now := time.Now()
	limit := arl.limiter.Limit()
	if limit == rate.Inf {
		r := arl.limiter.ReserveN(now, msgSize)
		return &produceReservation{mu: arl.cond.L, reservations: []*rate.Reservation{r}}, nil
	}

	burst := arl.limiter.Burst()
	limitError := func(reason string, rate float64) error {
		return merr.WrapErrServiceRateLimit(rate, fmt.Sprintf(
			"wal rate limit %s on pchannel %s (state=%s, rate=%g, burst=%d, msgSize=%d)",
			reason, arl.channel, state.String(), float64(limit), burst, msgSize))
	}
	if limit <= 0 {
		return nil, limitError("rejected", 0)
	}
	if burst < 0 || (burst == 0 && msgSize > 0) {
		return nil, limitError("burst exhausted", float64(limit))
	}

	// Even a zero-byte request must wait behind existing reservations.
	r := &produceReservation{mu: arl.cond.L}
	for remaining := msgSize; ; {
		chunk := min(remaining, burst)
		part := arl.limiter.ReserveN(now, chunk)
		if !part.OK() {
			r.cancelAt(now)
			return nil, limitError("exceeded", float64(limit))
		}
		r.reservations = append(r.reservations, part)
		remaining -= chunk
		if remaining == 0 {
			return r, nil
		}
	}
}

// UpdateRateLimitState updates the rate limit state.
func (arl *produceRateLimiter) UpdateRateLimitState(state ratelimit.RateLimitState) {
	arl.cond.L.Lock()
	defer arl.cond.L.Unlock()

	if arl.state == state {
		return
	}

	arl.cond.UnsafeBroadcast()
	defaultBurst := getDefaultBurst()
	switch state.State {
	case streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN:
		arl.limiter.SetLimit(rate.Limit(state.Rate))
		arl.limiter.SetBurst(defaultBurst)
	case streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_REJECT:
		arl.limiter.SetLimit(0)
		arl.limiter.SetBurst(0)
	case streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_NORMAL:
		arl.limiter.SetLimit(rate.Inf)
		arl.limiter.SetBurst(defaultBurst)
	}
	arl.state = state
	metrics.StreamingServiceClientRateLimitState.DeletePartialMatch(prometheus.Labels{
		metrics.WALChannelLabelName: arl.channel,
	})
	metrics.StreamingServiceClientRateLimitState.WithLabelValues(
		paramtable.GetStringNodeID(),
		arl.channel,
		state.State.String(),
	).Set(float64(state.Rate))
}

// WaitUntilAvailable waits until the rate limit is available.
func (arl *produceRateLimiter) WaitUntilAvailable(ctx context.Context) error {
	arl.cond.L.Lock()
	for arl.state.State == streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_REJECT {
		if err := arl.cond.Wait(ctx); err != nil {
			return err
		}
	}
	arl.cond.L.Unlock()
	return nil
}
