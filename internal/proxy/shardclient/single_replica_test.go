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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func newSingleReplicaTestPolicy(t *testing.T, policyName string, leaders []NodeInfo) (*LBPolicyImpl, LBBalancer) {
	t.Helper()
	paramtable.Init()
	mgr := NewShardClientMgr(mocks.NewMockMixCoordClient(t))
	mgr.collLeader[100] = &shardLeaders{shardLeaders: map[string][]NodeInfo{
		"ch": leaders,
	}}
	mgr.SetClientCreatorFunc(func(context.Context, string, int64) (types.QueryNodeClient, error) {
		return mocks.NewMockQueryNodeClient(t), nil
	})
	policy := NewLBPolicyImpl(mgr)
	var balancer LBBalancer
	switch policyName {
	case LatencyWeighted:
		balancer = NewLatencyWeightedBalancer(mgr)
	case LookAside:
		balancer = NewLookAsideBalancer(mgr)
	default:
		balancer = NewRoundRobinBalancer()
	}
	policy.getBalancer = func() LBBalancer { return balancer }
	return policy, balancer
}

func seedHedgeDelay(t *testing.T, policy *LBPolicyImpl, workload ChannelWorkload) {
	t.Helper()
	paramtable.Get().Save(paramtable.Get().ProxyCfg.HedgingEnabled.Key, "true")
	t.Cleanup(func() {
		paramtable.Get().Reset(paramtable.Get().ProxyCfg.HedgingEnabled.Key)
	})
	key := hedgeStatsKey(workload)
	for i := 0; i < 128; i++ {
		policy.hedging.ObserveRequest(key, 50*time.Millisecond)
	}
	_, enabled := policy.hedging.HedgeDelay(key)
	require.True(t, enabled, "hedging must be armed so ExecuteWithRetry enters executeHedged")
}

func TestExecuteWithRetrySingleReplicaMarking(t *testing.T) {
	for _, policyName := range []string{LatencyWeighted, LookAside, RoundRobin} {
		t.Run(policyName, func(t *testing.T) {
			t.Run("single replica sets marker and outgoing metadata", func(t *testing.T) {
				policy, _ := newSingleReplicaTestPolicy(t, policyName, []NodeInfo{
					{NodeID: 1, Address: "n1", Serviceable: true},
				})
				var gotSingle bool
				var gotHeader []string
				err := policy.ExecuteWithRetry(context.Background(), ChannelWorkload{
					CollectionID: 100, Channel: "ch", Nq: 1,
					Exec: func(ctx context.Context, _ int64, _ types.QueryNodeClient, _ string) error {
						gotSingle = contextutil.IsSingleReplica(ctx)
						md, _ := metadata.FromOutgoingContext(ctx)
						gotHeader = md.Get("milvus-single-replica")
						return nil
					},
				})
				require.NoError(t, err)
				assert.True(t, gotSingle)
				assert.Equal(t, []string{"1"}, gotHeader)
			})

			t.Run("two replicas with one unserviceable counts as single live replica including hedged path", func(t *testing.T) {
				for _, hedgeable := range []bool{false, true} {
					name := "serial"
					if hedgeable {
						name = "hedged"
					}
					t.Run(name, func(t *testing.T) {
						policy, _ := newSingleReplicaTestPolicy(t, policyName, []NodeInfo{
							{NodeID: 1, Address: "n1", Serviceable: true},
							{NodeID: 2, Address: "n2", Serviceable: false},
						})
						workload := ChannelWorkload{
							CollectionID: 100, Channel: "ch", Nq: 1, Hedgeable: hedgeable,
						}
						if hedgeable {
							seedHedgeDelay(t, policy, workload)
						}
						var gotSingle bool
						var gotHeader []string
						workload.Exec = func(ctx context.Context, _ int64, _ types.QueryNodeClient, _ string) error {
							gotSingle = contextutil.IsSingleReplica(ctx)
							md, _ := metadata.FromOutgoingContext(ctx)
							gotHeader = md.Get("milvus-single-replica")
							return nil
						}
						err := policy.ExecuteWithRetry(context.Background(), workload)
						require.NoError(t, err)
						assert.True(t, gotSingle)
						assert.Equal(t, []string{"1"}, gotHeader)
					})
				}
			})

			t.Run("two healthy replicas keep single-replica false on both first and final retry attempt", func(t *testing.T) {
				policy, _ := newSingleReplicaTestPolicy(t, policyName, []NodeInfo{
					{NodeID: 1, Address: "n1", Serviceable: true},
					{NodeID: 2, Address: "n2", Serviceable: true},
				})
				var attempts []bool
				var headers [][]string
				var nodes []int64
				// Include a spoofed incoming header to verify Proxy explicitly clears it.
				spoofedCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("milvus-single-replica", "1"))
				ctx, cancel := context.WithTimeout(spoofedCtx, time.Second)
				defer cancel()
				err := policy.ExecuteWithRetry(ctx, ChannelWorkload{
					CollectionID: 100, Channel: "ch", Nq: 1, OverloadRetryable: true,
					Exec: func(execCtx context.Context, node int64, _ types.QueryNodeClient, _ string) error {
						nodes = append(nodes, node)
						attempts = append(attempts, contextutil.IsSingleReplica(execCtx))
						md, _ := metadata.FromOutgoingContext(execCtx)
						headers = append(headers, md.Get("milvus-single-replica"))
						if len(nodes) == 1 {
							return merr.WrapErrTooManyRequests(10)
						}
						return nil
					},
				})
				require.NoError(t, err)
				require.Len(t, nodes, 2)
				assert.NotEqual(t, nodes[0], nodes[1])
				assert.Equal(t, []bool{false, false}, attempts)
				assert.Empty(t, headers[0])
				assert.Empty(t, headers[1])
			})

			t.Run("two healthy replicas on hedged path clear spoofed single-replica marker", func(t *testing.T) {
				policy, _ := newSingleReplicaTestPolicy(t, policyName, []NodeInfo{
					{NodeID: 1, Address: "n1", Serviceable: true},
					{NodeID: 2, Address: "n2", Serviceable: true},
				})
				workload := ChannelWorkload{
					CollectionID: 100, Channel: "ch", Nq: 1, Hedgeable: true,
				}
				seedHedgeDelay(t, policy, workload)
				spoofedCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("milvus-single-replica", "1"))
				var gotSingle bool
				var gotHeader []string
				workload.Exec = func(ctx context.Context, _ int64, _ types.QueryNodeClient, _ string) error {
					gotSingle = contextutil.IsSingleReplica(ctx)
					md, _ := metadata.FromOutgoingContext(ctx)
					gotHeader = md.Get("milvus-single-replica")
					return nil
				}
				require.NoError(t, policy.ExecuteWithRetry(spoofedCtx, workload))
				assert.False(t, gotSingle)
				assert.Empty(t, gotHeader)
			})

			t.Run("resource group scoping counts only leaders in the target group", func(t *testing.T) {
				policy, _ := newSingleReplicaTestPolicy(t, policyName, []NodeInfo{
					{NodeID: 1, Address: "n1", Serviceable: true, ResourceGroup: "rg-a"},
					{NodeID: 2, Address: "n2", Serviceable: true, ResourceGroup: "rg-b"},
				})
				var scopedSingle, unscopedSingle bool
				err := policy.ExecuteWithRetry(context.Background(), ChannelWorkload{
					CollectionID: 100, Channel: "ch", ResourceGroup: "rg-a", Nq: 1,
					Exec: func(ctx context.Context, _ int64, _ types.QueryNodeClient, _ string) error {
						scopedSingle = contextutil.IsSingleReplica(ctx)
						return nil
					},
				})
				require.NoError(t, err)
				assert.True(t, scopedSingle)

				err = policy.ExecuteWithRetry(context.Background(), ChannelWorkload{
					CollectionID: 100, Channel: "ch", Nq: 1,
					Exec: func(ctx context.Context, _ int64, _ types.QueryNodeClient, _ string) error {
						unscopedSingle = contextutil.IsSingleReplica(ctx)
						return nil
					},
				})
				require.NoError(t, err)
				assert.False(t, unscopedSingle)
			})
		})
	}
}

func TestExecuteWithRetrySingleLiveReplicaWhenPeerUnavailable(t *testing.T) {
	for _, policyName := range []string{LatencyWeighted, LookAside} {
		t.Run(policyName, func(t *testing.T) {
			policy, balancer := newSingleReplicaTestPolicy(t, policyName, []NodeInfo{
				{NodeID: 1, Address: "n1", Serviceable: true},
				{NodeID: 2, Address: "n2", Serviceable: true},
			})
			switch b := balancer.(type) {
			case *LatencyWeightedBalancer:
				b.isNodeAvailable(2)
				health, ok := b.metricsMap.Get(int64(2))
				require.True(t, ok)
				health.unavailable.Store(true)
			case *LookAsideBalancer:
				m := &CostMetrics{}
				m.unavailable.Store(true)
				b.metricsMap.Insert(int64(2), m)
			}
			var gotSingle bool
			err := policy.ExecuteWithRetry(context.Background(), ChannelWorkload{
				CollectionID: 100, Channel: "ch", Nq: 1,
				Exec: func(ctx context.Context, _ int64, _ types.QueryNodeClient, _ string) error {
					gotSingle = contextutil.IsSingleReplica(ctx)
					return nil
				},
			})
			require.NoError(t, err)
			assert.True(t, gotSingle)
		})
	}
}

func TestExecuteWithRetryChannelBlacklistSingleLiveReplica(t *testing.T) {
	for _, policyName := range []string{LookAside, RoundRobin} {
		t.Run(policyName, func(t *testing.T) {
			t.Run("one of two replicas blacklisted counts as single live replica", func(t *testing.T) {
				policy, _ := newSingleReplicaTestPolicy(t, policyName, []NodeInfo{
					{NodeID: 1, Address: "n1", Serviceable: true},
					{NodeID: 2, Address: "n2", Serviceable: true},
				})
				policy.blacklist.Add("ch", 2)

				var gotSingle bool
				var gotNode int64
				err := policy.ExecuteWithRetry(context.Background(), ChannelWorkload{
					CollectionID: 100, Channel: "ch", Nq: 1,
					Exec: func(ctx context.Context, node int64, _ types.QueryNodeClient, _ string) error {
						gotNode = node
						gotSingle = contextutil.IsSingleReplica(ctx)
						return nil
					},
				})
				require.NoError(t, err)
				assert.Equal(t, int64(1), gotNode)
				assert.True(t, gotSingle)
			})

			t.Run("all replicas blacklisted falls back to multi-replica", func(t *testing.T) {
				paramtable.Init()
				coord := mocks.NewMockMixCoordClient(t)
				coord.EXPECT().GetShardLeaders(mock.Anything, mock.Anything).Return(&querypb.GetShardLeadersResponse{
					Status: merr.Success(),
					Shards: []*querypb.ShardLeadersList{{
						ChannelName: "ch",
						NodeIds:     []int64{1, 2},
						NodeAddrs:   []string{"n1", "n2"},
						Serviceable: []bool{true, true},
					}},
				}, nil)
				mgr := NewShardClientMgr(coord)
				mgr.collLeader[100] = &shardLeaders{shardLeaders: map[string][]NodeInfo{
					"ch": {
						{NodeID: 1, Address: "n1", Serviceable: true},
						{NodeID: 2, Address: "n2", Serviceable: true},
					},
				}}
				mgr.SetClientCreatorFunc(func(context.Context, string, int64) (types.QueryNodeClient, error) {
					return mocks.NewMockQueryNodeClient(t), nil
				})
				policy := NewLBPolicyImpl(mgr)
				var balancer LBBalancer = NewRoundRobinBalancer()
				if policyName == LookAside {
					balancer = NewLookAsideBalancer(mgr)
				}
				policy.getBalancer = func() LBBalancer { return balancer }
				policy.blacklist.Add("ch", 1)
				policy.blacklist.Add("ch", 2)

				var gotSingle bool
				err := policy.ExecuteWithRetry(context.Background(), ChannelWorkload{
					CollectionID: 100, Channel: "ch", Nq: 1,
					Exec: func(ctx context.Context, _ int64, _ types.QueryNodeClient, _ string) error {
						gotSingle = contextutil.IsSingleReplica(ctx)
						return nil
					},
				})
				require.NoError(t, err)
				assert.False(t, gotSingle)
			})
		})
	}
}
