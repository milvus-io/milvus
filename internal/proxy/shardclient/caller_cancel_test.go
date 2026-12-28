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
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

// A caller that cancels while the RPC to the delegator is in flight gets the
// cancellation back as a gRPC status. A hedgeable request with more than one
// replica runs in a hedged round, which must return it as the caller's own
// context error like the plain path does, so that merr.Code and the request
// metrics see a cancellation and not an unexpected error.
func TestHedgeableCallerCanceledInFlight(t *testing.T) {
	rpcErr := status.Error(codes.Canceled, "context canceled")
	// precondition: merr alone does not recognize a gRPC cancel status
	require.EqualValues(t, 65535, merr.Code(rpcErr))

	h := newHedgeHarness(t, 1, 2)
	h.warm(1, 2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := atomic.NewInt32(0)
	err := h.policy.ExecuteWithRetry(ctx, ChannelWorkload{
		Channel: hedgeTestChannel, StatsClass: hedgeTestClass, Nq: 1, Hedgeable: true,
		Exec: func(context.Context, UniqueID, types.QueryNodeClient, string) error {
			calls.Inc()
			cancel()
			return rpcErr
		},
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, merr.CanceledCode, merr.Code(err))
	require.Equal(t, merr.CanceledCode, merr.Status(err).GetCode())
	require.EqualValues(t, 1, calls.Load())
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
	excluded := typeutil.NewUniqueSet()
	_, _, err := h.policy.executeHedged(ctx, workload, h.balancer, h.balancer,
		NodeInfo{NodeID: 1, Address: "localhost", Serviceable: true}, false, time.Now(), time.Minute,
		&excluded)
	require.ErrorIs(t, err, rpcErr)
	require.Equal(t, merr.CanceledCode, merr.Code(err))

	// the same status while the caller is still waiting did not come from the
	// caller, and stays what it is
	_, _, err = h.policy.executeHedged(context.Background(), workload, h.balancer, h.balancer,
		NodeInfo{NodeID: 1, Address: "localhost", Serviceable: true}, false, time.Now(), time.Minute,
		&excluded)
	require.ErrorIs(t, err, rpcErr)
	require.NotEqual(t, merr.CanceledCode, merr.Code(err))
}
