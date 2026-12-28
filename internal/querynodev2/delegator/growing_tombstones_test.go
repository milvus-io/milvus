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

package delegator

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGrowingTombstoneFences(t *testing.T) {
	var retired growingTombstones
	retired.retire(nil)
	retired.retire([]int64{1, 2})
	require.True(t, retired.contains(1))
	ctx := context.Background()
	require.ErrorIs(t, retired.maintain(ctx, 100, func(context.Context) (uint64, error) {
		return 0, context.DeadlineExceeded
	}), context.DeadlineExceeded)
	require.True(t, retired.contains(2))
	require.NoError(t, retired.maintain(ctx, 101, func(context.Context) (uint64, error) {
		// Retired during allocation, so ID 3 needs the next batch's fence.
		retired.retire([]int64{3})
		return 120, nil
	}))
	retired.retire([]int64{1})
	require.NoError(t, retired.maintain(ctx, 120, func(context.Context) (uint64, error) {
		return 130, nil
	}))
	require.True(t, retired.contains(1))
	require.True(t, retired.contains(2))
	require.NoError(t, retired.maintain(ctx, 121, nil))
	require.False(t, retired.contains(1))
	require.False(t, retired.contains(2))
	require.True(t, retired.contains(3))
	require.NoError(t, retired.maintain(ctx, 131, nil))
	require.False(t, retired.contains(3))
}

func TestGrowingTombstoneTargetSyncDedup(t *testing.T) {
	var retired growingTombstones
	ctx := context.Background()

	retired.retireTarget(nil, nil)
	require.NoError(t, retired.maintain(ctx, 100, func(context.Context) (uint64, error) {
		t.Fatal("empty target should not allocate")
		return 0, nil
	}))

	// Initial target retires sealed and dropped IDs once.
	retired.retireTarget([]int64{1, 2}, []int64{3})
	require.True(t, retired.contains(1))
	require.True(t, retired.contains(2))
	require.True(t, retired.contains(3))
	calls := 0
	require.NoError(t, retired.maintain(ctx, 100, func(context.Context) (uint64, error) {
		calls++
		return 120, nil
	}))
	require.Equal(t, 1, calls)
	require.NoError(t, retired.maintain(ctx, 121, nil))
	require.False(t, retired.contains(1))
	require.False(t, retired.contains(2))
	require.False(t, retired.contains(3))

	// Repeated steady-state target sync with the same IDs must not re-retire or allocate TSOs.
	retired.retireTarget([]int64{1, 2}, []int64{3})
	require.False(t, retired.contains(1))
	require.False(t, retired.contains(2))
	require.False(t, retired.contains(3))
	require.NoError(t, retired.maintain(ctx, 122, func(context.Context) (uint64, error) {
		t.Fatal("steady-state target sync should not allocate a new timestamp")
		return 0, nil
	}))

	// Compaction moves ID 2 from sealed to dropped and introduces new sealed ID 4.
	retired.retireTarget([]int64{1, 4}, []int64{2, 3})
	require.False(t, retired.contains(1))
	require.False(t, retired.contains(2))
	require.False(t, retired.contains(3))
	require.True(t, retired.contains(4))
	require.NoError(t, retired.maintain(ctx, 130, func(context.Context) (uint64, error) {
		calls++
		return 150, nil
	}))
	require.Equal(t, 2, calls)
	require.NoError(t, retired.maintain(ctx, 151, nil))
	require.False(t, retired.contains(4))
}

func TestGrowingTombstoneWorkerShutdown(t *testing.T) {
	var retired growingTombstones
	retired.retire([]int64{1})
	started := make(chan struct{})
	ctx, cancelNode := context.WithCancel(context.Background())
	defer cancelNode()
	finished := make(chan struct{})
	attempts := 0
	stop := retired.start(ctx, "ch", time.Second, func() uint64 { return 99 }, func(ctx context.Context) (uint64, error) {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		attempts++
		if attempts == 1 {
			return 0, context.DeadlineExceeded
		}
		defer close(finished)
		close(started)
		<-ctx.Done()
		return 0, ctx.Err()
	})
	defer stop()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("worker did not request a timestamp")
	}
	require.True(t, retired.contains(1))
	retired.retire([]int64{2})
	require.True(t, retired.contains(2))
	cancelNode()
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatal("node shutdown did not cancel timestamp allocation")
	}
}
