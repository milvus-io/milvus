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
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// The error returned to the caller is deliberately independent of the routing
// evidence observed from either sibling. Both completion orders must refresh.
func TestHedgeRouteInvalidationSurvivesCompletionOrder(t *testing.T) {
	for _, routeFirst := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			h := newHedgeHarness(t, 1, 2)
			h.warm(1, 2)
			changed := false
			workload := ChannelWorkload{Channel: hedgeTestChannel, StatsClass: hedgeTestClass, Nq: 1, Exec: func(_ context.Context, node int64, _ types.QueryNodeClient, _ string) error {
				route := node == 1
				if route == routeFirst {
					time.Sleep(5 * time.Millisecond)
				} else {
					time.Sleep(10 * time.Millisecond)
				}
				if route {
					return RouteInvalidated(merr.ErrCollectionNotLoaded)
				}
				return merr.ErrServiceUnavailable
			}}
			excluded := typeutil.NewUniqueSet()
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			calls := 0
			started := time.Now()
			err := retryWithReplicaBackoff(ctx, 2, &changed, func() (bool, bool, error) {
				calls++
				changed = false
				if calls == 2 {
					return false, false, nil
				}
				again, sent, err := h.policy.executeHedged(ctx, workload, h.balancer, h.balancer, NodeInfo{NodeID: 1, Serviceable: true}, false, time.Now(), time.Millisecond, nil, &excluded, &changed)
				require.True(t, sent)
				require.True(t, changed)
				return again, false, err
			})
			require.NoError(t, err)
			require.Equal(t, 2, calls)
			require.Less(t, time.Since(started), 100*time.Millisecond)
		})
	}
}

func TestHedgeCallerCancellationIsTerminal(t *testing.T) {
	for _, policy := range []string{LatencyWeighted, LookAside, RoundRobin} {
		for _, prior := range []bool{false, true} {
			for _, delay := range []time.Duration{0, time.Millisecond} {
				synctest.Test(t, func(t *testing.T) {
					h := newHedgeHarness(t, 1, 2)
					var balancer LBBalancer = h.balancer
					lw := h.balancer
					if policy == LookAside {
						balancer = NewLookAsideBalancer(h.policy.clientMgr)
						lw = nil
					}
					if policy == RoundRobin {
						balancer = NewRoundRobinBalancer()
						lw = nil
					}
					finished := make(chan struct{})
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					workload := ChannelWorkload{Channel: hedgeTestChannel, Nq: 1, Exec: func(context.Context, int64, types.QueryNodeClient, string) error {
						defer close(finished)
						cancel()
						time.Sleep(delay)
						return status.Error(codes.Canceled, "caller canceled")
					}}
					excluded := typeutil.NewUniqueSet()
					calls := 0
					fn := func() (bool, error) {
						calls++
						if prior && calls == 1 {
							return true, merr.ErrServiceUnavailable
						}
						again, _, err := h.policy.executeHedged(ctx, workload, balancer, lw, NodeInfo{NodeID: 1, Serviceable: true}, false, time.Now(), time.Hour, nil, &excluded, nil)
						require.False(t, again)
						require.ErrorIs(t, err, context.Canceled)
						return again, err
					}
					var err error
					if lw != nil {
						err = retryWithReplicaBackoff(ctx, 3, nil, func() (bool, bool, error) { again, err := fn(); return again, true, err })
					} else {
						err = retry.Handle(ctx, fn, retry.Attempts(3))
					}
					if prior {
						require.ErrorIs(t, err, merr.ErrServiceUnavailable)
						require.Equal(t, 2, calls)
					} else {
						require.ErrorIs(t, err, context.Canceled)
						require.Equal(t, 1, calls)
					}
					<-finished
					synctest.Wait()
				})
			}
		}
	}
}
