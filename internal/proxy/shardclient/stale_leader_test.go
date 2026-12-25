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

package shardclient

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// A Proxy that still has the shard leaders of a released collection cached
// fails on the old delegator first, and then asks the coordinator, which
// answers that the collection is not loaded and marks it as an input error. The
// request must end with that answer, as on a Proxy without the stale cache, and
// not with the delegator's unmarked error after the remaining retries.
func TestStaleLeadersThenReleased(t *testing.T) {
	paramtable.Init()
	const collectionID = int64(100)
	for _, policy := range []string{RoundRobin, LatencyWeighted} {
		t.Run(policy, func(t *testing.T) {
			pt := paramtable.Get()
			pt.Save(pt.ProxyCfg.ReplicaSelectionPolicy.Key, policy)
			t.Cleanup(func() { pt.Reset(pt.ProxyCfg.ReplicaSelectionPolicy.Key) })

			// the cache is stale until the first attempt fails and drops it
			stale := atomic.NewBool(true)
			nodes := []NodeInfo{{NodeID: 1, Address: "localhost", Serviceable: true}}
			released := merr.WrapErrAsInputError(merr.WrapErrCollectionNotLoaded(collectionID))
			mgr := NewMockShardClientManager(t)
			mgr.EXPECT().GetShard(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				RunAndReturn(func(context.Context, bool, string, string, int64, string) ([]NodeInfo, error) {
					if stale.Load() {
						return nodes, nil
					}
					return nil, released
				})
			mgr.EXPECT().GetClient(mock.Anything, mock.Anything).Return(mocks.NewMockQueryNodeClient(t), nil).Maybe()

			lb := NewLBPolicyImpl(mgr)
			lb.retryOnReplica = 3
			var balancer LBBalancer = NewRoundRobinBalancer()
			if policy == LatencyWeighted {
				balancer = NewLatencyWeightedBalancer(mgr)
			}
			lb.getBalancer = func() LBBalancer { return balancer }

			calls := atomic.NewInt32(0)
			err := lb.ExecuteWithRetry(context.Background(), ChannelWorkload{
				CollectionID: collectionID, Channel: hedgeTestChannel, StatsClass: hedgeTestClass, Nq: 1,
				Exec: func(context.Context, UniqueID, types.QueryNodeClient, string) error {
					calls.Inc()
					stale.Store(false)
					return merr.WrapErrCollectionNotLoaded(collectionID)
				},
			})
			require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
			require.Equal(t, merr.InputError, merr.GetErrorType(err))
			require.Equal(t, "true", merr.Status(err).GetExtraInfo()[merr.InputErrorFlagKey])
			require.EqualValues(t, 1, calls.Load())
		})
	}
}
