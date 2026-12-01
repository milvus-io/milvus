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
	"sync"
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

func TestLegacySelectionUsesAttemptSnapshot(t *testing.T) {
	a := NodeInfo{NodeID: 1, Serviceable: true, ResourceGroup: "rg"}
	b := NodeInfo{NodeID: 2, Serviceable: true, ResourceGroup: "rg"}
	outside := NodeInfo{NodeID: 3, Serviceable: true, ResourceGroup: "other"}
	for _, policy := range []string{RoundRobin, LookAside} {
		for _, tc := range []struct {
			name            string
			initial, actual []NodeInfo
			group           string
			hedge, overload bool
		}{
			{name: "added_replica", initial: []NodeInfo{a}, actual: []NodeInfo{a, b}, hedge: true},
			{name: "removed_replica", initial: []NodeInfo{a, b}, actual: []NodeInfo{a}},
			{name: "scoped_single", initial: []NodeInfo{a}, actual: []NodeInfo{a, outside}, group: "rg"},
			{name: "overload_new_alternative", initial: []NodeInfo{a}, actual: []NodeInfo{a, b}, overload: true},
		} {
			t.Run(policy+"/"+tc.name, func(t *testing.T) {
				h := newHedgeHarness(t, 1, 2)
				pt := paramtable.Get()
				pt.Save(pt.ProxyCfg.ReplicaSelectionPolicy.Key, policy)
				mgr := NewMockShardClientManager(t)
				reads := 0
				mgr.EXPECT().GetShard(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(context.Context, bool, string, string, int64, string) ([]NodeInfo, error) {
					reads++
					if reads == 1 {
						return tc.initial, nil
					}
					return tc.actual, nil
				})
				mgr.EXPECT().GetClient(mock.Anything, mock.Anything).Return(mocks.NewMockQueryNodeClient(t), nil)
				h.policy.clientMgr = mgr
				var balancer LBBalancer = NewRoundRobinBalancer()
				if policy == LookAside {
					balancer = NewLookAsideBalancer(mgr)
				}
				h.policy.getBalancer = func() LBBalancer { return balancer }
				synctest.Test(t, func(t *testing.T) {
					release := make(chan struct{})
					primaryDone := make(chan struct{})
					var calls []int64
					var callsMu sync.Mutex
					err := h.policy.ExecuteWithRetry(t.Context(), ChannelWorkload{
						Channel: hedgeTestChannel, StatsClass: hedgeTestClass, Nq: 1, PreferredNodeID: 1, ResourceGroup: tc.group, Hedgeable: true, OverloadRetryable: true,
						Exec: func(_ context.Context, node int64, _ types.QueryNodeClient, _ string) error {
							callsMu.Lock()
							calls = append(calls, node)
							callsMu.Unlock()
							if node == 1 {
								defer close(primaryDone)
								if tc.overload {
									return merr.ErrServiceTooManyRequests
								}
								if tc.hedge {
									<-release
								} else {
									time.Sleep(50 * time.Millisecond)
								}
							}
							return nil
						},
					})
					close(release)
					<-primaryDone
					synctest.Wait()
					require.NoError(t, err)
					if tc.hedge || tc.overload {
						require.Equal(t, []int64{1, 2}, calls)
					} else {
						require.Equal(t, []int64{1}, calls)
					}
					key := hedgeStatsKey(ChannelWorkload{Channel: hedgeTestChannel, StatsClass: hedgeTestClass, ResourceGroup: tc.group})
					shard := h.policy.hedging.shardFor(key)
					shard.mu.Lock()
					defer shard.mu.Unlock()
					if tc.hedge || tc.overload {
						require.NotNil(t, shard.keys[key])
						require.NotEmpty(t, shard.keys[key].requests.ring)
					} else {
						require.Empty(t, shard.keys)
					}
				})
			})
		}
	}
}
