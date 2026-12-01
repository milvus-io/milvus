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

	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/grpcclient"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
)

func TestWeightedRetryStopsBeforeUndispatchedRequest(t *testing.T) {
	// Obtain the real ClientBase marker instead of fabricating its error chain.
	base := &grpcclient.ClientBase[querypb.QueryNodeClient]{}
	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	_, localErr := base.Call(expired, func(querypb.QueryNodeClient) (any, error) {
		t.Fatal("expired request entered RPC callback")
		return nil, nil
	})
	require.True(t, grpcclient.IsRequestNotDispatched(localErr))
	h := newHedgeHarness(t, 1, 2)
	calls := 0
	var lastNode int64
	err := h.policy.ExecuteWithRetry(t.Context(), ChannelWorkload{
		Channel: hedgeTestChannel, StatsClass: hedgeTestClass, Nq: 1,
		Exec: func(_ context.Context, node int64, _ types.QueryNodeClient, _ string) error {
			calls++
			lastNode = node
			if calls == 1 {
				return merr.ErrChannelNotAvailable
			}
			return localErr
		},
	})
	require.ErrorIs(t, err, merr.ErrChannelNotAvailable)
	require.Equal(t, 2, calls)
	require.Zero(t, h.inflight())
	shard := h.balancer.shardFor(hedgeTestKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	require.Zero(t, shard.replicas[replicaKey{hedgeTestKey, lastNode}].failures)
}

func TestWeightedRetryStopsOnCallerCancellation(t *testing.T) {
	h := newHedgeHarness(t, 1, 2)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	var lastNode int64
	err := h.policy.ExecuteWithRetry(ctx, ChannelWorkload{
		Channel: hedgeTestChannel, StatsClass: hedgeTestClass, Nq: 1,
		Exec: func(_ context.Context, node int64, _ types.QueryNodeClient, _ string) error {
			calls++
			lastNode = node
			if calls == 1 {
				return merr.ErrChannelNotAvailable
			}
			cancel()
			return context.Canceled
		},
	})
	require.ErrorIs(t, err, merr.ErrChannelNotAvailable)
	require.Equal(t, 2, calls)
	require.Zero(t, h.inflight())
	shard := h.balancer.shardFor(hedgeTestKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	require.Zero(t, shard.replicas[replicaKey{hedgeTestKey, lastNode}].failures)
}
