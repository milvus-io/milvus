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

package dag

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRetryHooksFallbackAndCosts(t *testing.T) {
	e := NewExecutor(ExecConfig{CostMerger: addCost})
	var sequence []string
	held, optimized := true, true
	var failures []error
	var decoded int
	var previous Ref[int]
	cfg := RetryConfig{
		MaxAttempts: 4,
		WrapRetryLoop: func(ctx context.Context, loop func(context.Context) error) error {
			require.True(t, held)
			held = false
			sequence = append(sequence, "suspend")
			defer func() { held = true; sequence = append(sequence, "restore") }()
			return loop(ctx)
		},
		WrapAttempt: func(ctx context.Context, read func(context.Context) error) error {
			require.False(t, held)
			held = true
			sequence = append(sequence, "acquire")
			defer func() { held = false; sequence = append(sequence, "release") }()
			return read(ctx)
		},
		Build: func(_ context.Context, n int) (Attempt, error) {
			require.True(t, held)
			sequence = append(sequence, "build")
			require.Equal(t, n < 3, optimized)
			if n > 1 {
				require.Len(t, failures, 1)
			}
			var b Builder
			input := AddInput[int](&b, "number")
			output := Add(&b, NewFuncNode(NodeSpec{ID: "scan"}.WithDeps(input), func(_ context.Context, _ *ExecContext, in Inputs) (Result[int], error) {
				value, err := MustRead(in, input)
				if value == 1 {
					return Continue(0, 1000), merr.WrapErrServiceUnavailableMsg("retry worker")
				}
				return Continue(value, value*10), err
			}))
			graph := build(t, &b, output.NodeID())
			return Attempt{Graph: graph, Inputs: []InputValue{input.Bind(n)}, Decode: func(r *RunResult) error {
				require.True(t, held)
				if previous.NodeID() != "" {
					_, err := MustRead(r, previous)
					require.ErrorContains(t, err, "another graph")
				}
				previous = output
				var err error
				decoded, err = MustRead(r, output)
				return err
			}}, nil
		},
		OnError: func(_ context.Context, err error) (bool, error) {
			require.False(t, held)
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			failures = append(failures, err)
			sequence = append(sequence, "refresh")
			return true, nil
		},
		OnSuccess: func(_ context.Context, r *RunResult) (bool, error) {
			require.False(t, held)
			require.Equal(t, decoded, r.Outputs[0])
			if optimized && decoded < 3 {
				optimized = false
				sequence = append(sequence, "fallback")
				return true, nil
			}
			return false, nil
		},
	}
	result, err := e.RunWithRetry(t.Context(), cfg)
	require.NoError(t, err)
	require.True(t, held)
	require.Equal(t, []string{"suspend", "acquire", "build", "release", "refresh", "acquire", "build", "release", "fallback", "acquire", "build", "release", "restore"}, sequence)
	require.Equal(t, 30, result.Cost)
	require.Equal(t, 3, decoded)
}

func TestRetryTerminalError(t *testing.T) {
	e := NewExecutor(ExecConfig{})
	terminal := merr.WrapErrServiceUnavailableMsg("real terminal error")
	canceled := merr.WrapErrServiceInternalMsg("parent canceled")
	for _, tc := range []string{"exhausted", "rejected", "policy", "before", "during", "admission", "decode", "restore"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			calls := 0
			if tc == "before" {
				cancel(canceled)
			}
			cfg := RetryConfig{
				MaxAttempts: 3,
				Build: func(_ context.Context, n int) (Attempt, error) {
					calls++
					switch tc {
					case "during":
						cancel(canceled)
					case "decode", "restore":
						var b Builder
						Add(&b, constant(NodeSpec{ID: "end"}, 0))
						return Attempt{Graph: build(t, &b, "end"), Decode: func(*RunResult) error {
							if tc == "decode" {
								return terminal
							}
							return nil
						}}, nil
					}
					if n < 3 && tc == "exhausted" {
						return Attempt{}, merr.WrapErrServiceInternalMsg("earlier error")
					}
					return Attempt{}, terminal
				},
				OnError: func(_ context.Context, err error) (bool, error) {
					if tc == "policy" {
						return false, terminal
					}
					return tc == "exhausted", nil
				},
			}
			switch tc {
			case "admission":
				cfg.WrapAttempt = func(context.Context, func(context.Context) error) error { return terminal }
			case "restore":
				cfg.WrapRetryLoop = func(ctx context.Context, loop func(context.Context) error) error {
					require.NoError(t, loop(ctx))
					return terminal
				}
			}
			r, err := e.RunWithRetry(ctx, cfg)
			require.Nil(t, r)
			switch tc {
			case "before", "during":
				require.Same(t, canceled, err)
			default:
				require.Same(t, terminal, err)
			}
			switch tc {
			case "before", "admission":
				require.Zero(t, calls)
			case "exhausted":
				require.Equal(t, 3, calls)
			default:
				require.Equal(t, 1, calls)
			}
		})
	}
}

func TestNestedRetriesShareBudget(t *testing.T) {
	e := NewExecutor(ExecConfig{PoolCap: 1})
	var inner, outer int
	failure := merr.WrapErrServiceUnavailableMsg("exhausted")
	retry := func(context.Context, error) (bool, error) { return true, nil }
	cfg := RetryConfig{
		MaxAttempts: 4, OnError: retry,
		Build: func(context.Context, int) (Attempt, error) {
			outer++
			var b Builder
			Add(&b, NewFuncNode(NodeSpec{ID: "outer"}, func(ctx context.Context, _ *ExecContext, _ Inputs) (Result[int], error) {
				_, err := e.RunWithRetry(ctx, RetryConfig{
					MaxAttempts: 3, OnError: retry,
					Build: func(context.Context, int) (Attempt, error) {
						inner++
						return Attempt{}, failure
					},
				})
				return Result[int]{}, err
			}))
			return Attempt{Graph: build(t, &b, "outer")}, nil
		},
	}
	_, err := e.RunWithRetry(t.Context(), cfg)
	require.Same(t, failure, err)
	require.Equal(t, 2, outer)
	require.Equal(t, 4, inner)
}

func TestRetryLoopCancellationAfterAttempt(t *testing.T) {
	var b Builder
	Add(&b, constant(NodeSpec{ID: "end"}, 1))
	g := build(t, &b, "end")
	stopped := merr.WrapErrServiceInternalMsg("loop stopped")
	terminal := merr.WrapErrServiceUnavailableMsg("final read failed")
	for _, failure := range []error{nil, terminal} {
		var stop context.CancelCauseFunc
		r, err := NewExecutor(ExecConfig{}).RunWithRetry(t.Context(), RetryConfig{
			MaxAttempts: 2,
			WrapRetryLoop: func(ctx context.Context, loop func(context.Context) error) error {
				ctx, stop = context.WithCancelCause(ctx)
				defer stop(nil)
				return loop(ctx)
			},
			WrapAttempt: func(ctx context.Context, read func(context.Context) error) error {
				defer stop(stopped)
				return read(ctx)
			},
			Build: func(context.Context, int) (Attempt, error) {
				return Attempt{Graph: g}, failure
			},
		})
		require.Nil(t, r)
		if failure != nil {
			require.Same(t, terminal, err)
		} else {
			require.Same(t, stopped, err)
		}
	}
}

func TestCanceledRun(t *testing.T) {
	e := NewExecutor(ExecConfig{})
	ctx, cancel := context.WithCancelCause(t.Context())
	cause := merr.WrapErrServiceInternalMsg("already canceled")
	cancel(cause)
	var b Builder
	Add(&b, constant(NodeSpec{ID: "x"}, 1))
	_, err := e.Run(ctx, build(t, &b, "x"))
	require.Same(t, cause, err)
}

func TestRetryCanceledDuringRecovery(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	cause := merr.WrapErrServiceInternalMsg("cancel while waiting")
	calls := 0
	_, err := NewExecutor(ExecConfig{}).RunWithRetry(ctx, RetryConfig{
		MaxAttempts: 2,
		Build: func(context.Context, int) (Attempt, error) {
			calls++
			return Attempt{}, merr.WrapErrServiceUnavailableMsg("recoverable")
		},
		OnError: func(context.Context, error) (bool, error) {
			cancel(cause)
			return true, nil
		},
	})
	require.Same(t, cause, err)
	require.Equal(t, 1, calls)
}
