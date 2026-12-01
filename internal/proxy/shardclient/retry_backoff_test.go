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

	"github.com/milvus-io/milvus/pkg/v2/util/merr"
)

func TestReplicaBackoffRetainsExecutionError(t *testing.T) {
	for _, tc := range []struct {
		name     string
		attempts int
		second   error
		want     error
	}{
		{"deadline_on_final_attempt", 2, context.DeadlineExceeded, merr.ErrChannelNotAvailable},
		{"deadline_before_more_attempts", 3, context.DeadlineExceeded, merr.ErrChannelNotAvailable},
		{"latest_execution_error", 2, merr.ErrSegmentNotLoaded, merr.ErrSegmentNotLoaded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
				defer cancel()
				calls := 0
				err := retryWithReplicaBackoff(ctx, tc.attempts, func() (bool, bool, error) {
					calls++
					if calls == 1 {
						return true, false, merr.ErrChannelNotAvailable
					}
					if tc.second == context.DeadlineExceeded {
						time.Sleep(50 * time.Millisecond)
					}
					return true, false, tc.second
				})
				require.ErrorIs(t, err, tc.want)
				require.Equal(t, 2, calls)
			})
		})
	}
	for _, executionErr := range []error{merr.ErrChannelNotAvailable, context.DeadlineExceeded} {
		err := retryWithReplicaBackoff(t.Context(), 1, func() (bool, bool, error) { return true, false, executionErr })
		require.ErrorIs(t, err, executionErr, "one failed attempt must never return nil")
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		calls := 0
		err := retryWithReplicaBackoff(ctx, 2, func() (bool, bool, error) {
			calls++
			go func() { time.Sleep(time.Millisecond); cancel() }()
			return true, false, merr.ErrChannelNotAvailable
		})
		require.ErrorIs(t, err, merr.ErrChannelNotAvailable)
		require.Equal(t, 1, calls)
	})
}
