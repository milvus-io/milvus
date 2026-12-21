// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package shardclient

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// A caller that cancels while the RPC to the delegator is in flight gets the
// cancellation back as a gRPC status. Every execution path must return it as
// the caller's own context error, so that merr.Code and the request metrics
// see a cancellation and not an unexpected error.
func TestCallerCanceledInFlight(t *testing.T) {
	rpcErr := status.Error(codes.Canceled, "context canceled")
	// precondition: merr alone does not recognize a gRPC cancel status
	require.EqualValues(t, 65535, merr.Code(rpcErr))

	for _, tc := range []struct {
		name     string
		hedging  bool
		balancer func(h *hedgeHarness) LBBalancer
	}{
		{"latency weighted", false, func(h *hedgeHarness) LBBalancer { return h.balancer }},
		{"latency weighted, hedged", true, func(h *hedgeHarness) LBBalancer { return h.balancer }},
		{"round robin", false, func(*hedgeHarness) LBBalancer { return NewRoundRobinBalancer() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHedgeHarness(t, 1, 2)
			h.warm(1, 2)
			balancer := tc.balancer(h)
			h.policy.getBalancer = func() LBBalancer { return balancer }

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := atomic.NewInt32(0)
			err := h.policy.ExecuteWithRetry(ctx, ChannelWorkload{
				Channel: hedgeTestChannel, StatsClass: hedgeTestClass, Nq: 1, Hedgeable: tc.hedging,
				Exec: func(context.Context, UniqueID, types.QueryNodeClient, string) error {
					calls.Inc()
					cancel()
					return rpcErr
				},
			})
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, merr.CanceledCode, merr.Code(err))
			require.Equal(t, merr.CanceledCode, merr.Status(err).GetCode())
			if !tc.hedging {
				// a hedged round may notice the canceled context before the
				// result of the attempt, and then returns the context error alone
				require.ErrorIs(t, err, rpcErr)
			}
			require.EqualValues(t, 1, calls.Load())
		})

		// the same status while the caller is still waiting did not come from
		// the caller: it stays what it is and another replica is tried
		t.Run(tc.name+", remote cancel", func(t *testing.T) {
			h := newHedgeHarness(t, 1, 2)
			h.warm(1, 2)
			balancer := tc.balancer(h)
			h.policy.getBalancer = func() LBBalancer { return balancer }

			calls := atomic.NewInt32(0)
			err := h.policy.ExecuteWithRetry(t.Context(), ChannelWorkload{
				Channel: hedgeTestChannel, StatsClass: hedgeTestClass, Nq: 1, Hedgeable: tc.hedging,
				Exec: func(context.Context, UniqueID, types.QueryNodeClient, string) error {
					calls.Inc()
					return rpcErr
				},
			})
			require.Error(t, err)
			require.NotErrorIs(t, err, context.Canceled)
			require.NotEqual(t, merr.CanceledCode, merr.Code(err))
			require.Greater(t, calls.Load(), int32(1))
		})
	}
}

// canceledSilently reports the cancellation in Err but never closes Done, so
// that a hedged round always sees the result of the attempt first. With a real
// context the two race.
type canceledSilently struct {
	context.Context
	canceled *atomic.Bool
}

func (canceledSilently) Done() <-chan struct{} { return nil }

func (c canceledSilently) Err() error {
	if c.canceled.Load() {
		return context.Canceled
	}
	return nil
}

func TestHedgedAttemptCallerCanceled(t *testing.T) {
	h := newHedgeHarness(t, 1, 2)
	h.warm(1, 2)
	rpcErr := status.Error(codes.Canceled, "context canceled")
	ctx := canceledSilently{Context: context.Background(), canceled: atomic.NewBool(false)}
	workload := ChannelWorkload{
		Channel: hedgeTestChannel, StatsClass: hedgeTestClass, Nq: 1,
		Exec: func(context.Context, UniqueID, types.QueryNodeClient, string) error {
			ctx.canceled.Store(true)
			return rpcErr
		},
	}
	requestExcluded, excluded := typeutil.NewUniqueSet(), typeutil.NewUniqueSet()
	_, _, err := h.policy.executeHedged(ctx, workload, h.balancer, h.balancer,
		NodeInfo{NodeID: 1, Address: "localhost", Serviceable: true}, false, time.Now(), time.Minute,
		&requestExcluded, &excluded)
	require.ErrorIs(t, err, rpcErr)
	require.Equal(t, merr.CanceledCode, merr.Code(err))
}

// A write whose outcome is unknown must keep that error even if the caller
// canceled: a plain cancellation would look safe to replay.
func TestCallerCanceledKeepsUnknownWriteOutcome(t *testing.T) {
	h := newHedgeHarness(t, 1, 2)
	for name, balancer := range map[string]LBBalancer{"latency weighted": h.balancer, "round robin": NewRoundRobinBalancer()} {
		t.Run(name, func(t *testing.T) {
			h.policy.getBalancer = func() LBBalancer { return balancer }
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			err := h.policy.ExecuteWithRetry(ctx, ChannelWorkload{
				Channel: hedgeTestChannel, StatsClass: hedgeTestClass, Nq: 1,
				Exec: func(context.Context, UniqueID, types.QueryNodeClient, string) error {
					cancel()
					return merr.Wrap(merr.ErrServiceWriteOutcomeUnknown, "append timed out")
				},
			})
			require.ErrorIs(t, err, merr.ErrServiceWriteOutcomeUnknown)
			require.NotErrorIs(t, err, context.Canceled)
		})
	}
}
