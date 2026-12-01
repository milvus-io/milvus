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

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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
				err := retryWithReplicaBackoff(ctx, tc.attempts, nil, func() (bool, bool, error) {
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
		err := retryWithReplicaBackoff(t.Context(), 1, nil, func() (bool, bool, error) { return true, false, executionErr })
		require.ErrorIs(t, err, executionErr, "one failed attempt must never return nil")
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		calls := 0
		err := retryWithReplicaBackoff(ctx, 2, nil, func() (bool, bool, error) {
			calls++
			go func() { time.Sleep(time.Millisecond); cancel() }()
			return true, false, merr.ErrChannelNotAvailable
		})
		require.ErrorIs(t, err, merr.ErrChannelNotAvailable)
		require.Equal(t, 1, calls)
	})
}

func TestReplicaBackoffInvalidatedRoute(t *testing.T) {
	for _, recoverRoute := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			calls := 0
			start := time.Now()
			cause := merr.ErrCollectionNotLoaded
			marked := RouteInvalidated(cause)
			require.ErrorIs(t, marked, cause)
			require.Equal(t, merr.Code(cause), merr.Code(marked))
			require.Equal(t, merr.IsRetryableErr(cause), merr.IsRetryableErr(marked))
			require.Equal(t, merr.GetErrorType(cause), merr.GetErrorType(marked))
			err := retryWithReplicaBackoff(ctx, 10, nil, func() (bool, bool, error) {
				calls++
				if recoverRoute && calls == 2 {
					return false, false, nil
				}
				return true, false, merr.Wrap(marked, "RPC failed")
			})
			require.Equal(t, 2, calls, "only one fast refresh is permitted")
			require.Equal(t, 10*time.Millisecond, time.Since(start))
			if recoverRoute {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, cause)
			}
		})
	}
}

func TestReplicaBackoffCanceledResultKeepsCause(t *testing.T) {
	for _, outcome := range []error{context.Canceled, status.Error(codes.Canceled, "RPC canceled"), status.Error(codes.DeadlineExceeded, "RPC expired")} {
		for _, havePrevious := range []bool{false, true} {
			for _, again := range []bool{false, true} {
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					calls := 0
					err := retryWithReplicaBackoff(ctx, 3, nil, func() (bool, bool, error) {
						calls++
						if havePrevious && calls == 1 {
							return true, true, merr.ErrChannelNotAvailable
						}
						cancel()
						return again, false, merr.Wrap(outcome, "RPC result")
					})
					if havePrevious {
						require.ErrorIs(t, err, merr.ErrChannelNotAvailable)
					} else {
						require.ErrorIs(t, err, context.Canceled)
					}
				})
			}
		}
	}
	// A local cancellation must not reclassify a concrete InputError or success.
	for _, outcome := range []error{nil, merr.WrapErrParameterInvalidMsg("bad request")} {
		ctx, cancel := context.WithCancel(t.Context())
		err := retryWithReplicaBackoff(ctx, 1, nil, func() (bool, bool, error) { cancel(); return false, false, outcome })
		require.Equal(t, outcome, err)
	}
}
