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

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestWeightedRetryWaitsForEligibleLeader(t *testing.T) {
	paramtable.Init()
	for _, hedgeable := range []bool{false, true} {
		for _, tc := range []struct {
			name                                 string
			recovering, nonserviceable, overload bool
			wait                                 time.Duration
		}{
			{name: "recovering", recovering: true, wait: 200 * time.Millisecond},
			{name: "healthy_fast_failover", wait: 10 * time.Millisecond},
			{name: "serviceable_pool", recovering: true, nonserviceable: true, wait: 200 * time.Millisecond},
			{name: "overload_does_not_wait", recovering: true, overload: true},
		} {
			t.Run(tc.name+map[bool]string{false: "/unary", true: "/hedgeable"}[hedgeable], func(t *testing.T) {
				h := newHedgeHarness(t, 1, 2)
				infos := []NodeInfo{{NodeID: 1, Serviceable: true}, {NodeID: 2, Serviceable: true}}
				if tc.nonserviceable {
					infos = append(infos, NodeInfo{NodeID: 3, Serviceable: false})
				}
				mgr := NewMockShardClientManager(t)
				reads := 0
				mgr.EXPECT().GetShard(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(context.Context, bool, string, string, int64, string) ([]NodeInfo, error) {
					reads++
					return infos, nil
				})
				mgr.EXPECT().GetClient(mock.Anything, mock.Anything).Return(mocks.NewMockQueryNodeClient(t), nil)
				h.policy.clientMgr = mgr
				h.balancer.RegisterNodeInfo(infos)
				h.balancer.isNodeAvailable(2)
				health, _ := h.balancer.metricsMap.Get(int64(2))
				health.unavailable.Store(tc.recovering)
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 205*time.Millisecond)
					defer cancel()
					if tc.recovering && !tc.overload {
						go func() { time.Sleep(100 * time.Millisecond); health.unavailable.Store(false) }()
					}
					start := time.Now()
					var calls []int64
					err := h.policy.ExecuteWithRetry(ctx, ChannelWorkload{
						Channel: hedgeTestChannel, StatsClass: hedgeTestClass, Nq: 1, PreferredNodeID: 1, Hedgeable: hedgeable, OverloadRetryable: true,
						Exec: func(_ context.Context, node int64, _ types.QueryNodeClient, _ string) error {
							calls = append(calls, node)
							if node == 1 {
								if tc.overload {
									return merr.ErrServiceTooManyRequests
								}
								return merr.ErrChannelNotAvailable
							}
							return nil
						},
					})
					if tc.overload {
						require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
						require.Equal(t, []int64{1}, calls)
					} else {
						require.NoError(t, err)
						require.Equal(t, []int64{1, 2}, calls)
						require.Equal(t, 3, reads, "initial snapshot plus two successful selections; no empty selection/refresh")
					}
					require.Equal(t, tc.wait, time.Since(start))
				})
			})
		}
	}
}

func TestScopedSingleReplicaRetainsGlobalAccounting(t *testing.T) {
	h := newHedgeHarness(t, 1, 2)
	mgr := NewMockShardClientManager(t)
	mgr.EXPECT().GetShard(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]NodeInfo{{NodeID: 1, Serviceable: true, ResourceGroup: "a"}, {NodeID: 2, Serviceable: true, ResourceGroup: "b"}}, nil)
	mgr.EXPECT().GetClient(mock.Anything, mock.Anything).Return(mocks.NewMockQueryNodeClient(t), nil)
	h.policy.clientMgr = mgr
	workload := ChannelWorkload{Channel: hedgeTestChannel, StatsClass: hedgeTestClass, Nq: 1, ResourceGroup: "a", Hedgeable: true}
	key := statsKey(workload)
	shard := h.balancer.shardFor(key)
	calls := 0
	workload.Exec = func(_ context.Context, node int64, _ types.QueryNodeClient, _ string) error {
		calls++
		require.Equal(t, int64(1), node)
		shard.mu.Lock()
		state := shard.replicas[replicaKey{key, node}]
		inflight := 0
		if state != nil {
			inflight = state.inflight
		}
		shard.mu.Unlock()
		require.Equal(t, 1, inflight, "scoped primary must reserve global in-flight workload")
		return nil
	}
	require.NoError(t, h.policy.ExecuteWithRetry(t.Context(), workload))
	require.Equal(t, 1, calls)
	shard.mu.Lock()
	state := shard.replicas[replicaKey{key, 1}]
	var inflight int
	var count float64
	if state != nil {
		inflight = state.inflight
		count = state.count
	}
	shard.mu.Unlock()
	require.NotNil(t, state)
	require.Zero(t, inflight)
	require.Positive(t, count, "successful scoped request must train shared latency")
}

func TestHedgeSkipsUnavailableAlternative(t *testing.T) {
	paramtable.Init()
	for _, policy := range []string{LatencyWeighted, LookAside} {
		for _, tc := range []struct {
			name           string
			nonserviceable bool
		}{
			{name: "two_replicas"},
			{name: "serviceable_pool_unavailable", nonserviceable: true},
		} {
			t.Run(policy+"/"+tc.name, func(t *testing.T) {
				h := newHedgeHarness(t, 1, 2)
				pt := paramtable.Get()
				pt.Save(pt.ProxyCfg.ReplicaSelectionPolicy.Key, policy)
				pt.Save(pt.ProxyCfg.HedgingEnabled.Key, "true")
				pt.Save(pt.ProxyCfg.HedgingMinDelay.Key, "50ms")
				t.Cleanup(func() {
					pt.Reset(pt.ProxyCfg.ReplicaSelectionPolicy.Key)
					pt.Reset(pt.ProxyCfg.HedgingEnabled.Key)
					pt.Reset(pt.ProxyCfg.HedgingMinDelay.Key)
				})
				infos := []NodeInfo{{NodeID: 1, Serviceable: true}, {NodeID: 2, Serviceable: true}}
				if tc.nonserviceable {
					infos = append(infos, NodeInfo{NodeID: 3, Serviceable: false})
				}
				mgr := NewMockShardClientManager(t)
				forcedRefreshes := 0
				mgr.EXPECT().GetShard(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, withCache bool, _ string, _ string, _ int64, _ string) ([]NodeInfo, error) {
					if !withCache {
						forcedRefreshes++
					}
					return infos, nil
				})
				mgr.EXPECT().GetClient(mock.Anything, mock.Anything).Return(mocks.NewMockQueryNodeClient(t), nil)
				h.policy.clientMgr = mgr
				if policy == LatencyWeighted {
					h.balancer.isNodeAvailable(2)
					health, _ := h.balancer.metricsMap.Get(int64(2))
					health.unavailable.Store(true)
				} else {
					la := h.policy.balancerMap[LookAside].(*LookAsideBalancer)
					m := &CostMetrics{}
					m.unavailable.Store(true)
					la.metricsMap.Insert(int64(2), m)
					h.policy.getBalancer = func() LBBalancer { return la }
				}
				synctest.Test(t, func(t *testing.T) {
					var calls []int64
					err := h.policy.ExecuteWithRetry(t.Context(), ChannelWorkload{
						Channel: hedgeTestChannel, StatsClass: hedgeTestClass, Nq: 1, Hedgeable: true,
						Exec: func(_ context.Context, node int64, _ types.QueryNodeClient, _ string) error {
							calls = append(calls, node)
							time.Sleep(150 * time.Millisecond)
							return nil
						},
					})
					require.NoError(t, err)
					require.Equal(t, []int64{1}, calls)
					require.Zero(t, forcedRefreshes, "unavailable alternative must not arm a hedge timer or force GetShardLeaders")
				})
			})
		}
	}
}

func TestWeightedRetryClearsExclusionsWhenRemainingUnavailable(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name           string
		nonserviceable bool
	}{
		{name: "two_replicas"},
		{name: "serviceable_pool_unavailable", nonserviceable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHedgeHarness(t, 1, 2)
			infos := []NodeInfo{{NodeID: 1, Serviceable: true}, {NodeID: 2, Serviceable: true}}
			if tc.nonserviceable {
				infos = append(infos, NodeInfo{NodeID: 3, Serviceable: false})
			}
			mgr := NewMockShardClientManager(t)
			mgr.EXPECT().GetShard(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(infos, nil)
			mgr.EXPECT().GetClient(mock.Anything, mock.Anything).Return(mocks.NewMockQueryNodeClient(t), nil)
			h.policy.clientMgr = mgr
			h.balancer.RegisterNodeInfo(infos)
			h.balancer.isNodeAvailable(2)
			health, _ := h.balancer.metricsMap.Get(int64(2))
			health.unavailable.Store(true)
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
				defer cancel()
				start := time.Now()
				var calls []int64
				err := h.policy.ExecuteWithRetry(ctx, ChannelWorkload{
					Channel: hedgeTestChannel, StatsClass: hedgeTestClass, Nq: 1, Hedgeable: true,
					Exec: func(_ context.Context, node int64, _ types.QueryNodeClient, _ string) error {
						calls = append(calls, node)
						if len(calls) == 1 {
							return merr.ErrChannelNotAvailable
						}
						return nil
					},
				})
				require.NoError(t, err)
				require.Equal(t, []int64{1, 1}, calls)
				require.Equal(t, 200*time.Millisecond, time.Since(start))
			})
		})
	}
}
