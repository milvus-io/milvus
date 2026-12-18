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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func addCost(total, delta any) (any, error) {
	n, _ := total.(int)
	return n + delta.(int), nil
}

func TestJumpAndJoins(t *testing.T) {
	var b Builder
	root := Add(&b, NewFuncNode(NodeSpec{ID: "route", JumpTargets: []NodeID{"left", "right", "extra"}}, func(context.Context, *ExecContext, Inputs) (Result[int], error) {
		return JumpWithCost(20, 5, "left", "extra").WithProfile(NodeProfile{OutputRows: 20}), nil
	}))
	left := Add(&b, NewFuncNode(NodeSpec{ID: "left"}.WithDeps(root), func(_ context.Context, _ *ExecContext, in Inputs) (Result[int], error) {
		assert.True(t, IsShared(in, root))
		val, err := MustRead(in, root)
		return Result[int]{Action: ActionSkip, Output: val, Cost: 99, Profile: &NodeProfile{}}, err
	}))
	right := Add(&b, NewFuncNode(NodeSpec{ID: "right"}.WithDeps(root), func(context.Context, *ExecContext, Inputs) (Result[int], error) {
		panic("unselected branch ran")
	}))
	extra := Add(&b, constant(NodeSpec{ID: "extra"}.WithDeps(root), 2))
	merged := Add(&b, MergeExactlyOne(NodeSpec{ID: "merge"}, left, right))
	mandatory := AddInput[int](&b, "required")
	out := Add(&b, NewFuncNode(NodeSpec{ID: "result"}.WithDeps(mandatory, merged), func(_ context.Context, _ *ExecContext, in Inputs) (Result[int], error) {
		x, err := MustRead(in, mandatory)
		assert.NoError(t, err)
		y, err := MustRead(in, merged)
		return Continue(x+y, 4).WithProfile(NodeProfile{InputRows: 2, OutputRows: 1, OutputBytes: 8}), err
	}))
	// route produced data but did not activate its direct edge to any.
	anyBranch := Add(&b, NewFuncNode(NodeSpec{ID: "any", Join: JoinAny}.WithDeps(root, right, extra), func(_ context.Context, _ *ExecContext, in Inputs) (Result[int], error) {
		val, ready, err := ReadOptional(in, root)
		assert.NoError(t, err)
		assert.False(t, ready)
		assert.Zero(t, val)
		assert.False(t, IsShared(in, root))
		_, err = MustRead(in, root)
		assert.ErrorContains(t, err, "inactive")
		_, _, err = ReadOptional(in, mandatory)
		assert.ErrorContains(t, err, "undeclared")
		v, source, err := ReadExactlyOne(in, root, right, extra)
		assert.Equal(t, extra.NodeID(), source)
		return Continue(v), err
	}))
	g := build(t, &b, out.NodeID(), anyBranch.NodeID())
	result, err := NewExecutor(ExecConfig{TraceEnabled: true, CostMerger: addCost}).Run(t.Context(), g, mandatory.Bind(22))
	require.NoError(t, err)
	require.Equal(t, []any{42, 2}, result.Outputs)
	require.Equal(t, 9, result.Cost)
	events := make(map[NodeID]NodeTraceEvent)
	for _, ev := range result.Trace.Events {
		require.NotContains(t, events, ev.NodeID)
		events[ev.NodeID] = ev
	}
	require.Len(t, events, 8)
	require.Equal(t, Jumped, events["route"].Status)
	require.Equal(t, &NodeProfile{OutputRows: 20}, events["route"].Profile)
	require.Equal(t, []NodeID{"left", "extra"}, events["route"].JumpTo)
	require.Equal(t, BypassSkipped, events["left"].Status)
	require.Nil(t, events["left"].Cost)
	require.Equal(t, &NodeProfile{}, events["left"].Profile)
	require.Equal(t, CascadeSkipped, events["right"].Status)
	require.Nil(t, events["right"].Profile)
	require.Nil(t, events["extra"].Profile)
	require.Equal(t, Done, events["result"].Status)
	require.Equal(t, &NodeProfile{InputRows: 2, OutputRows: 1, OutputBytes: 8}, events["result"].Profile)
}

func TestFailedNodeProfileWithoutTrace(t *testing.T) {
	var b Builder
	Add(&b, NewFuncNode(NodeSpec{ID: "read"}, func(context.Context, *ExecContext, Inputs) (Result[int], error) {
		return Continue(0).WithProfile(NodeProfile{InputRows: 5}), merr.ErrServiceUnavailable
	}))
	var event NodeTraceEvent
	e := NewExecutor(ExecConfig{Observer: func(_ context.Context, ev NodeTraceEvent) { event = ev }})
	_, err := e.Run(t.Context(), build(t, &b, "read"))
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Equal(t, Failed, event.Status)
	require.Equal(t, &NodeProfile{InputRows: 5}, event.Profile)
}

func TestCascadeIsIterative(t *testing.T) {
	const depth = 12000
	var b Builder
	route := Add(&b, NewFuncNode(NodeSpec{ID: "route", JumpTargets: []NodeID{"winner"}}, func(context.Context, *ExecContext, Inputs) (Result[int], error) {
		return Jump(7, "winner"), nil
	}))
	winner := Add(&b, constant(NodeSpec{ID: "winner"}.WithDeps(route), 7))
	prev := route
	for i := range depth {
		prev = Add(&b, constant(NodeSpec{ID: NodeID(fmt.Sprint(i)), Join: JoinPolicy(i % 3)}.WithDeps(prev), 0))
	}
	end := Add(&b, MergeExactlyOne(NodeSpec{ID: "end"}, prev, winner))
	g := build(t, &b, end.NodeID())
	var skipped int
	e := NewExecutor(ExecConfig{Observer: func(_ context.Context, ev NodeTraceEvent) {
		if ev.Status == CascadeSkipped {
			skipped++
		}
	}})
	result, err := e.Run(t.Context(), g)
	require.NoError(t, err)
	require.Equal(t, depth, skipped)
	require.Equal(t, []any{7}, result.Outputs)
	require.Nil(t, result.Trace)
}

func TestRuntimeContractFailures(t *testing.T) {
	for _, tc := range []struct {
		name    string
		result  Result[int]
		allowed []NodeID
		reason  string
	}{
		{"undeclared", Jump(1, "end"), nil, "illegal jump"},
		{"missing target", Jump(1), []NodeID{"end"}, "empty jump"},
		{"duplicate", Jump(1, "end", "end"), []NodeID{"end"}, "illegal jump"},
		{"unexpected target", Jump(1, "else"), []NodeID{"end"}, "illegal jump"},
		{"unknown", Result[int]{Action: 42}, nil, "unknown action"},
		{"no merger", Continue(1, 2), nil, "cost merger"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b Builder
			r := Add(&b, NewFuncNode(NodeSpec{ID: "r", JumpTargets: tc.allowed}, func(context.Context, *ExecContext, Inputs) (Result[int], error) { return tc.result, nil }))
			Add(&b, constant(NodeSpec{ID: "end"}.WithDeps(r), 1))
			var last NodeTraceEvent
			e := NewExecutor(ExecConfig{Observer: func(_ context.Context, ev NodeTraceEvent) { last = ev }})
			_, err := e.Run(t.Context(), build(t, &b, "end"))
			require.ErrorContains(t, err, tc.reason)
			require.Equal(t, Failed, last.Status)
			require.ErrorIs(t, last.Err, merr.ErrServiceInternal)
		})
	}
	t.Run("double ready", func(t *testing.T) {
		var b Builder
		a := Add(&b, constant(NodeSpec{ID: "a"}, 1))
		c := Add(&b, constant(NodeSpec{ID: "b"}, 1))
		Add(&b, MergeExactlyOne(NodeSpec{ID: "end"}, a, c))
		_, err := NewExecutor(ExecConfig{}).Run(t.Context(), build(t, &b, "end"))
		require.ErrorContains(t, err, "2 active inputs")
	})
	t.Run("skipped output", func(t *testing.T) {
		var b Builder
		root := Add(&b, NewFuncNode(NodeSpec{ID: "root", JumpTargets: []NodeID{"yes"}}, func(context.Context, *ExecContext, Inputs) (Result[int], error) {
			return Jump(1, "yes"), nil
		}))
		Add(&b, constant(NodeSpec{ID: "yes"}.WithDeps(root), 1))
		Add(&b, constant(NodeSpec{ID: "no"}.WithDeps(root), 0))
		_, err := NewExecutor(ExecConfig{}).Run(t.Context(), build(t, &b, "yes", "no"))
		require.ErrorContains(t, err, "was skipped")
	})
	t.Run("cost merger", func(t *testing.T) {
		var b Builder
		Add(&b, NewFuncNode(NodeSpec{ID: "r"}, func(context.Context, *ExecContext, Inputs) (Result[int], error) { return Continue(1, 2), nil }))
		failure := merr.WrapErrServiceInternalMsg("overflow")
		e := NewExecutor(ExecConfig{CostMerger: func(any, any) (any, error) { return nil, failure }})
		result, err := e.Run(t.Context(), build(t, &b, "r"))
		require.Nil(t, result)
		require.Same(t, failure, err)
	})
}

func TestGraphReentry(t *testing.T) {
	type payload struct{ rows [][]int }
	const calls = 40
	var b Builder
	original := AddInput[*payload](&b, "original")
	alias := Add(&b, NewFuncNode(NodeSpec{ID: "alias"}.WithDeps(original), func(_ context.Context, _ *ExecContext, in Inputs) (Result[*payload], error) {
		v, err := MustRead(in, original)
		assert.True(t, IsShared(in, original))
		return Skip(v), err
	}))
	changed := Add(&b, NewFuncNode(NodeSpec{ID: "changed"}.WithDeps(alias), func(_ context.Context, _ *ExecContext, in Inputs) (Result[*payload], error) {
		v, err := MustRead(in, alias)
		assert.False(t, IsShared(in, alias))
		return Continue(&payload{rows: [][]int{{v.rows[0][0] + 1}, v.rows[1]}}), err
	}))
	graph := build(t, &b, original.NodeID(), changed.NodeID())
	var events atomic.Int64
	executor := NewExecutor(ExecConfig{PoolCap: 3, Observer: func(_ context.Context, _ NodeTraceEvent) { events.Add(1) }})
	var wg sync.WaitGroup
	shared := []int{42}
	for i := range calls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			input := &payload{rows: [][]int{{i}, shared}}
			r, err := executor.Run(t.Context(), graph, original.Bind(input))
			if !assert.NoError(t, err) {
				return
			}
			x, err := MustRead(r, changed)
			assert.NoError(t, err)
			assert.Equal(t, i+1, x.rows[0][0])
			assert.Same(t, &shared[0], &x.rows[1][0])
			assert.Equal(t, i, input.rows[0][0])
			assert.Same(t, input, r.Outputs[0])
		}()
	}
	wg.Wait()
	require.EqualValues(t, 3*calls, events.Load())
}

func TestNestedGraph(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	ctx = trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}}))
	e := NewExecutor(ExecConfig{PoolCap: 1, TraceEnabled: true, Tracer: otel.Tracer("dag"), CostMerger: addCost})
	var b Builder
	childOutput := Add(&b, NewFuncNode(NodeSpec{ID: "child"}, func(ctx context.Context, ec *ExecContext, _ Inputs) (Result[int], error) {
		assert.NotNil(t, ec.Tracer)
		assert.True(t, ec.TraceEnabled)
		assert.True(t, trace.SpanContextFromContext(ctx).IsValid())
		return Continue(42, 3), nil
	}))
	child := build(t, &b, childOutput.NodeID())
	for _, name := range []NodeID{"one", "two"} {
		Add(&b, NestedQueryNode(NodeSpec{ID: name}, e, func(context.Context, Inputs) (*Graph, Ref[int], error) {
			return child, childOutput, nil
		}))
	}
	parent := build(t, &b, "one", "two")
	r, err := e.Run(ctx, parent)
	require.NoError(t, err)
	require.Equal(t, []any{42, 42}, r.Outputs)
	require.Equal(t, 6, r.Cost)
	require.Len(t, r.Trace.Events, 2)
	for _, event := range r.Trace.Events {
		require.Len(t, event.SubTrace.Events, 1)
		require.Equal(t, NodeID("child"), event.SubTrace.Events[0].NodeID)
	}

	t.Run("failed build", func(t *testing.T) {
		Add(&b, NestedQueryNode(NodeSpec{ID: "outer"}, e, func(context.Context, Inputs) (*Graph, Ref[int], error) {
			return nil, Ref[int]{}, merr.WrapErrServiceInternalMsg("build failed")
		}))
		_, err := e.Run(ctx, build(t, &b, "outer"))
		require.ErrorContains(t, err, "build failed")
	})
}

func TestNestedGraphGuards(t *testing.T) {
	for _, tc := range []struct {
		name   string
		limit  int
		count  int
		cycle  bool
		reason string
	}{
		{"self", 0, 1, true, "recursive graph cycle"},
		{"cross graph", 0, 3, true, "recursive graph cycle"},
		{"default depth", 0, 10, false, "nesting depth exceeds 8"},
		{"custom depth", 1, 3, false, "nesting depth exceeds 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			e := NewExecutor(ExecConfig{PoolCap: 1, MaxNestingDepth: tc.limit})
			graphs := make([]*Graph, tc.count)
			outputs := make([]Ref[int], tc.count)
			for i := range graphs {
				var b Builder
				if !tc.cycle && i == tc.count-1 {
					outputs[i] = Add(&b, constant(NodeSpec{ID: "leaf"}, 1))
				} else {
					outputs[i] = Add(&b, NestedQueryNode(NodeSpec{ID: "step"}, e, func(context.Context, Inputs) (*Graph, Ref[int], error) {
						j := (i + 1) % len(graphs)
						return graphs[j], outputs[j], nil
					}))
				}
				graphs[i] = build(t, &b, outputs[i].NodeID())
			}
			_, err := e.Run(ctx, graphs[0])
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.ErrorContains(t, err, tc.reason)
		})
	}
}

func TestBoundedNestedFailure(t *testing.T) {
	// A sibling waiting for cancellation must not take the only slot needed
	// to run the child or report its failure to the outer scheduler.
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	e := NewExecutor(ExecConfig{PoolCap: 1})
	failure := merr.WrapErrServiceUnavailableMsg("child failed")
	var b Builder
	leaf := Add(&b, NewFuncNode(NodeSpec{ID: "leaf"}, func(context.Context, *ExecContext, Inputs) (Result[int], error) {
		return Result[int]{}, failure
	}))
	child := build(t, &b, leaf.NodeID())
	Add(&b, NestedQueryNode(NodeSpec{ID: "outer"}, e, func(context.Context, Inputs) (*Graph, Ref[int], error) {
		return child, leaf, nil
	}))
	Add(&b, NewFuncNode(NodeSpec{ID: "sibling"}, func(ctx context.Context, _ *ExecContext, _ Inputs) (Result[int], error) {
		<-ctx.Done()
		return Result[int]{}, context.Cause(ctx)
	}))
	_, err := e.Run(ctx, build(t, &b, "outer", "sibling"))
	require.ErrorIs(t, err, failure)
	require.Empty(t, e.pool)
}

func TestConcurrentChildrenShareCallerSlot(t *testing.T) {
	for _, limit := range []int{1, 2, 4} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			e := NewExecutor(ExecConfig{PoolCap: limit})
			inner := NewExecutor(ExecConfig{})
			var b Builder
			var active atomic.Int32
			var once sync.Once
			full := make(chan struct{})
			Add(&b, NewFuncNode(NodeSpec{ID: "leaf"}, func(ctx context.Context, _ *ExecContext, _ Inputs) (Result[int], error) {
				n := int(active.Add(1))
				defer active.Add(-1)
				assert.LessOrEqual(t, n, limit)
				if n == limit {
					once.Do(func() { close(full) })
				}
				// Require all slots to be usable, including the caller's.
				select {
				case <-full:
					return Continue(1), nil
				case <-ctx.Done():
					return Result[int]{}, context.Cause(ctx)
				}
			}))
			child := build(t, &b, "leaf")
			Add(&b, NewFuncNode(NodeSpec{ID: "parent"}, func(ctx context.Context, _ *ExecContext, _ Inputs) (Result[int], error) {
				const calls = 8
				done := make(chan error, calls)
				for range calls {
					go func() {
						_, err := inner.Run(ctx, child)
						done <- err
					}()
				}
				for range calls {
					assert.NoError(t, <-done)
				}
				return Continue(calls), nil
			}))
			_, err := e.Run(ctx, build(t, &b, "parent"))
			require.NoError(t, err)
			require.Empty(t, e.pool)
			require.Zero(t, active.Load())
		})
	}
}

func TestBoundedPoolStopsDispatchOnFailure(t *testing.T) {
	var b Builder
	first := merr.WrapErrServiceInternalMsg("first worker failed")
	Add(&b, NewFuncNode(NodeSpec{ID: "first"}, func(context.Context, *ExecContext, Inputs) (Result[int], error) {
		return Result[int]{}, first
	}))
	var started atomic.Bool
	Add(&b, NewFuncNode(NodeSpec{ID: "queued"}, func(context.Context, *ExecContext, Inputs) (Result[int], error) {
		started.Store(true)
		return Continue(2), nil
	}))
	g := build(t, &b, "first", "queued")
	e := NewExecutor(ExecConfig{PoolCap: 1})
	for range 30 {
		_, err := e.Run(t.Context(), g)
		require.Same(t, first, err)
		require.False(t, started.Load())
		require.Empty(t, e.pool)
	}
}

func TestCanceledQueuedWorker(t *testing.T) {
	cause := merr.WrapErrServiceInternalMsg("stop before dispatch")
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	var b Builder
	input := AddInput[int](&b, "source")
	Add(&b, constant(NodeSpec{ID: "queued"}.WithDeps(input), 1))
	e := NewExecutor(ExecConfig{Observer: func(_ context.Context, ev NodeTraceEvent) {
		if ev.NodeID == "source" {
			cancel(cause)
		}
	}})
	g := build(t, &b, "queued")
	_, err := e.Run(ctx, g, input.Bind(1))
	require.Same(t, cause, err)
	// Cancellation can also arrive between dispatch and goroutine start.
	done := make(chan completion, 1)
	e.work(ctx, g.nodes[1], snapshot{}, nil, done)
	require.Same(t, cause, (<-done).err)
}

func TestExactlyOneRejectsBeforeLaterDispatch(t *testing.T) {
	// A and B become ready together while the routing source is skipped.
	// Settling that last edge must fail before running an unrelated consumer.
	var b Builder
	a := AddInput[int](&b, "a")
	c := AddInput[int](&b, "b")
	skipped := Add(&b, constant(NodeSpec{ID: "skipped", Join: JoinAny}, 0))
	var called atomic.Bool
	Add(&b, NewFuncNode(NodeSpec{ID: "other"}, func(context.Context, *ExecContext, Inputs) (Result[int], error) {
		called.Store(true)
		return Continue(1), nil
	}))
	Add(&b, MergeExactlyOne(NodeSpec{ID: "join"}, a, c, skipped))
	g := build(t, &b, "join", "other")
	_, err := NewExecutor(ExecConfig{}).Run(t.Context(), g, a.Bind(1), c.Bind(2))
	require.ErrorContains(t, err, "2 active inputs")
	require.False(t, called.Load())
}
