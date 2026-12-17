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
	"slices"
	"sync/atomic"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const defaultMaxNestingDepth = 8

type Executor struct {
	ec       ExecContext
	merge    CostMerger
	maxDepth int
	pool     chan struct{}
}

func NewExecutor(cfg ExecConfig) *Executor {
	e := &Executor{
		ec:       ExecContext{Tracer: cfg.Tracer, TraceEnabled: cfg.TraceEnabled, Observer: cfg.Observer},
		merge:    cfg.CostMerger,
		maxDepth: cfg.MaxNestingDepth,
	}
	if e.maxDepth <= 0 {
		e.maxDepth = defaultMaxNestingDepth
	}
	if cfg.PoolCap > 0 {
		e.pool = make(chan struct{}, cfg.PoolCap)
	}
	return e
}

type (
	stackKey  struct{}
	callStack struct {
		graphs   []uint64
		maxDepth int
		pool     chan struct{}
	}
)

// The synchronous caller lends its slot directly to its children. Returning
// it to the general pool would let an unrelated sibling starve the child.
type callerSlotKey struct{}

// Run executes one attempt. Workers receive an immutable call path, so
// siblings can independently call the same subgraph without a false cycle.
func (e *Executor) Run(ctx context.Context, g *Graph, args ...InputValue) (*RunResult, error) {
	if cause := context.Cause(ctx); cause != nil {
		return nil, cause
	}
	parent, nested := ctx.Value(stackKey{}).(callStack)
	depthLimit, pool := e.maxDepth, e.pool
	if nested {
		depthLimit = min(depthLimit, parent.maxDepth)
		if parent.pool != nil {
			pool = parent.pool
		}
	}
	if len(parent.graphs) > depthLimit {
		return nil, merr.WrapErrServiceInternalMsg("dag: nesting depth exceeds %d", depthLimit)
	}
	if slices.Contains(parent.graphs, g.id) {
		return nil, merr.WrapErrServiceInternalMsg("dag: recursive graph cycle at %d", g.id)
	}
	path := callStack{graphs: append(slices.Clip(parent.graphs), g.id), maxDepth: depthLimit, pool: pool}
	ctx = context.WithValue(ctx, stackKey{}, path)
	callerSlot, _ := ctx.Value(callerSlotKey{}).(chan struct{})
	s := &scheduler{
		executor: e, graph: g, pool: pool, callerSlot: callerSlot,
		states: make([]nodeState, len(g.nodes)),
		queue:  make([]*vertex, 0, len(g.nodes)),
		doneCh: make(chan completion, len(g.nodes)),
	}
	if err := s.prepare(args); err != nil {
		return nil, err
	}
	runCtx, runCancel := context.WithCancel(ctx)
	err := s.schedule(runCtx)

	// Stop dispatch, immediately wake all blocked receivers, then drain.
	// A late producer's handle is registered into the already closing set.
	runCancel()
	s.streams.closeAll()
	for s.running > 0 {
		c := <-s.doneCh
		s.workerDone(c)
		_ = s.streams.register(c.result.Output, c.v.mode, c.result.Action)
		s.record(ctx, c.v, NodeTraceEvent{Status: Failed, Err: err, Profile: c.result.Profile})
	}
	closeErr := s.streams.wait()
	if cause := context.Cause(ctx); cause != nil {
		return nil, cause
	}
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return s.result()
}

type nodeState struct {
	pendingCount, readyCount int
	in                       snapshot
	done                     bool
	value                    any
}

type completion struct {
	v      *vertex
	slot   chan struct{}
	result Result[any]
	err    error
}

// Only the scheduler goroutine accesses states, queue, trace and cost. Each
// edge is written exactly once, before its consumer receives the snapshot.
type scheduler struct {
	executor   *Executor
	graph      *Graph
	pool       chan struct{}
	callerSlot chan struct{}
	states     []nodeState
	queue      []*vertex
	running    int
	doneCh     chan completion
	streams    streamTracker
	trace      *ExecutionTrace
	cost       any
}

func (s *scheduler) prepare(args []InputValue) error {
	if s.executor.ec.TraceEnabled {
		s.trace = &ExecutionTrace{}
	}
	if len(args) != len(s.graph.inputs) {
		return merr.WrapErrServiceInternalMsg("dag: got %d inputs, want %d", len(args), len(s.graph.inputs))
	}
	seen := make(map[NodeID]bool, len(args))
	for _, arg := range args {
		r := arg.ref
		v := s.graph.inputs[r.id]
		if v == nil || r.graphID != s.graph.id || r.slot != v.slot || r.typ != v.typ || seen[r.id] {
			return merr.WrapErrServiceInternalMsg("dag: invalid input binding for %q", r.id)
		}
		seen[r.id] = true
		s.states[v.index].value = arg.value
	}
	for _, v := range s.graph.nodes {
		state := &s.states[v.index]
		state.pendingCount = len(v.deps)
		state.in.id = s.graph.id
		if state.pendingCount == 0 {
			s.queue = append(s.queue, v)
		} else {
			state.in.edges = make(map[int]edge, state.pendingCount)
		}
	}
	return nil
}

func (s *scheduler) schedule(ctx context.Context) error {
	for len(s.queue) > 0 || s.running > 0 {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		// This is the only reader of doneCh. Give already posted completions
		// priority, including failures, over dispatching the next FIFO entry.
		var acquire, borrow chan struct{}
		if len(s.queue) > 0 && len(s.doneCh) == 0 {
			v := s.queue[0]
			state := &s.states[v.index]
			ready := state.readyCount == len(v.deps)
			if v.spec.Join != JoinAll {
				ready = state.readyCount > 0
			}
			switch {
			case !ready:
				s.queue = s.queue[1:]
				s.record(ctx, v, NodeTraceEvent{Status: CascadeSkipped})
				if err := s.propagate(ctx, v, nil); err != nil {
					return err
				}
				continue
			case v.run == nil:
				s.queue = s.queue[1:]
				if err := s.complete(ctx, completion{v: v, result: Continue(state.value)}); err != nil {
					return err
				}
				continue
			case s.pool == nil:
				s.dispatch(ctx, nil)
				continue
			default:
				acquire, borrow = s.pool, s.callerSlot
				// Prefer the caller's idle slot before competing for more.
				select {
				case borrow <- struct{}{}:
					s.dispatch(ctx, borrow)
					continue
				default:
				}
			}
		}
		// A nil acquire disables dispatch. Never wait for a slot without
		// also servicing completions and parent cancellation.
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case c := <-s.doneCh:
			s.workerDone(c)
			if err := s.complete(ctx, c); err != nil {
				return err
			}
		case acquire <- struct{}{}:
			s.dispatch(ctx, acquire)
		case borrow <- struct{}{}:
			s.dispatch(ctx, borrow)
		}
	}
	return nil
}

func (s *scheduler) dispatch(ctx context.Context, slot chan struct{}) {
	v := s.queue[0]
	s.queue = s.queue[1:]
	s.running++
	go s.executor.work(ctx, v, s.states[v.index].in, slot, s.doneCh)
}

// Release only when the completion is received. A failing worker must not
// free the last slot for queued work before the scheduler sees its error.
func (s *scheduler) workerDone(c completion) {
	s.running--
	if c.slot != nil {
		<-c.slot
	}
}

func (e *Executor) work(ctx context.Context, v *vertex, in snapshot, slot chan struct{}, done chan<- completion) {
	c := completion{v: v, slot: slot}
	defer func() {
		if p := recover(); p != nil {
			c.err = merr.WrapErrServiceInternalMsg("dag: node %q panicked: %v", v.spec.ID, p)
		}
		done <- c
	}()
	if slot != nil {
		ctx = context.WithValue(ctx, callerSlotKey{}, make(chan struct{}, 1))
	}
	if ctx.Err() != nil {
		c.err = context.Cause(ctx)
		return
	}
	ec := e.ec
	if ec.Tracer != nil {
		nodeCtx, span := ec.Tracer.Start(ctx, string(v.spec.ID))
		defer span.End()
		ctx = nodeCtx
	}
	c.result, c.err = v.run(ctx, &ec, in)
}

func (s *scheduler) complete(ctx context.Context, c completion) error {
	v, r := c.v, c.result
	err := s.streams.register(r.Output, v.mode, r.Action)
	if c.err != nil {
		err = c.err
	} else if err == nil && v.hidesStream(r.Output) {
		err = merr.WrapErrServiceInternalMsg("dag: materialized output %q contains a stream", v.spec.ID)
	}
	var status NodeStatus
	var targets map[NodeID]bool
	if err == nil {
		status, targets, err = v.route(r)
	}
	if status == BypassSkipped {
		r.Cost = nil
	}
	if err == nil && r.Cost != nil {
		if s.executor.merge == nil {
			err = merr.WrapErrServiceInternalMsg("dag: missing cost merger for %q", v.spec.ID)
		} else {
			s.cost, err = s.executor.merge(s.cost, r.Cost)
		}
	}
	if err != nil {
		s.record(ctx, v, NodeTraceEvent{Status: Failed, Err: err, Profile: r.Profile})
		return err
	}
	state := &s.states[v.index]
	state.done, state.value = true, r.Output
	s.record(ctx, v, NodeTraceEvent{Status: status, JumpTo: r.JumpTo, Cost: r.Cost, Profile: r.Profile, SubTrace: r.SubTrace})
	return s.propagate(ctx, v, targets)
}

func (v *vertex) route(r Result[any]) (NodeStatus, map[NodeID]bool, error) {
	switch r.Action {
	case ActionContinue:
		return Done, nil, nil
	case ActionSkip:
		return BypassSkipped, nil, nil
	case ActionJump:
		if len(r.JumpTo) == 0 {
			return Failed, nil, merr.WrapErrServiceInternalMsg("dag: empty jump on %q", v.spec.ID)
		}
		targets := make(map[NodeID]bool, len(r.JumpTo))
		for _, id := range r.JumpTo {
			if !v.targets[id] || targets[id] {
				return Failed, nil, merr.WrapErrServiceInternalMsg("dag: illegal jump from %q to %q", v.spec.ID, id)
			}
			targets[id] = true
		}
		return Jumped, targets, nil
	default:
		return Failed, nil, merr.WrapErrServiceInternalMsg("dag: unknown action %d on %q", r.Action, v.spec.ID)
	}
}

func (s *scheduler) propagate(ctx context.Context, v *vertex, targets map[NodeID]bool) error {
	source := &s.states[v.index]
	active := v.consumers()
	if targets != nil {
		active -= len(v.out) - len(targets)
	}
	for _, next := range v.out {
		dest := &s.states[next.index]
		var input edge
		if source.done && (targets == nil || targets[next.spec.ID]) {
			input = edge{value: source.value, ready: true, shared: active > 1}
			dest.readyCount++
		}
		dest.in.edges[v.slot] = input
		dest.pendingCount--
		if dest.pendingCount == 0 {
			if next.spec.Join == JoinExactlyOne && dest.readyCount > 1 {
				err := merr.WrapErrServiceInternalMsg("dag: exactly-one join %q has %d active inputs", next.spec.ID, dest.readyCount)
				s.record(ctx, next, NodeTraceEvent{Status: Failed, Err: err})
				return err
			}
			s.queue = append(s.queue, next)
		}
	}
	return nil
}

func (s *scheduler) result() (*RunResult, error) {
	result := &RunResult{
		snapshot: snapshot{id: s.graph.id, edges: make(map[int]edge, len(s.graph.outputs))},
		Cost:     s.cost, Trace: s.trace,
	}
	for _, v := range s.graph.outputs {
		state := &s.states[v.index]
		if !state.done {
			return nil, merr.WrapErrServiceInternalMsg("dag: output %q was skipped", v.spec.ID)
		}
		result.Outputs = append(result.Outputs, state.value)
		result.edges[v.slot] = edge{value: state.value, ready: true, shared: v.consumers() > 1}
	}
	return result, nil
}

// RetryWrapper runs its callback synchronously once, or returns an admission
// error. WrapRetryLoop can release a host slot while waiting. WrapAttempt
// reacquires it only for the actual read and releases it before policy work.
type RetryWrapper func(context.Context, func(context.Context) error) error

// Attempt is rebuilt for every attempt. Decode captures this compilation's
// output refs and is called before the read wrapper releases its slot.
type Attempt struct {
	Graph  *Graph
	Inputs []InputValue
	Decode func(*RunResult) error
}

type RetryConfig struct {
	MaxAttempts   int // Includes the initial attempt. Values below one mean one.
	Build         func(context.Context, int) (Attempt, error)
	WrapRetryLoop RetryWrapper
	WrapAttempt   RetryWrapper
	OnError       func(context.Context, error) (retry bool, err error)
	OnSuccess     func(context.Context, *RunResult) (retry bool, err error)
}

type budgetKey struct{}

func wrap(ctx context.Context, wrapper RetryWrapper, fn func(context.Context) error) error {
	if wrapper == nil {
		return fn(ctx)
	}
	return wrapper(ctx, fn)
}

// RunWithRetry keeps policy and mutable request state in the caller. Nested
// loops share the outermost allowance for extra attempts. Exhaustion keeps
// the last real outcome, without replacing it with a synthetic retry error.
func (e *Executor) RunWithRetry(ctx context.Context, cfg RetryConfig) (*RunResult, error) {
	if cause := context.Cause(ctx); cause != nil {
		return nil, cause
	}
	limit := max(1, cfg.MaxAttempts)
	budget, ok := ctx.Value(budgetKey{}).(*atomic.Int64)
	if !ok {
		budget = &atomic.Int64{}
		budget.Store(int64(limit - 1))
		ctx = context.WithValue(ctx, budgetKey{}, budget)
	}
	var selected *RunResult
	err := wrap(ctx, cfg.WrapRetryLoop, func(loopCtx context.Context) error {
		for attempt := 1; ; attempt++ {
			if cause := context.Cause(loopCtx); cause != nil {
				return cause
			}
			var result *RunResult
			failure := wrap(loopCtx, cfg.WrapAttempt, func(readCtx context.Context) error {
				a, err := cfg.Build(readCtx, attempt)
				if err != nil {
					return err
				}
				result, err = e.Run(readCtx, a.Graph, a.Inputs...)
				if err == nil && a.Decode != nil {
					return a.Decode(result)
				}
				return err
			})
			if cause := context.Cause(loopCtx); cause != nil {
				// A wrapper may cancel its own context when releasing a
				// slot. Only the original parent's cause overrides a real
				// attempt failure (checked after WrapRetryLoop returns).
				if failure != nil {
					return failure
				}
				return cause
			}
			if failure == nil {
				selected = result
			} else {
				selected = nil
			}
			if attempt >= limit || budget.Load() <= 0 {
				return failure
			}
			var retry bool
			var err error
			if failure != nil && cfg.OnError != nil {
				retry, err = cfg.OnError(loopCtx, failure)
			} else if failure == nil && cfg.OnSuccess != nil {
				retry, err = cfg.OnSuccess(loopCtx, result)
			}
			if err != nil {
				return err
			}
			if !retry || budget.Add(-1) < 0 {
				return failure
			}
		}
	})
	if cause := context.Cause(ctx); cause != nil {
		return nil, cause
	}
	if err != nil {
		return nil, err
	}
	return selected, nil
}
