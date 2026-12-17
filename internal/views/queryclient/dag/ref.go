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
	"reflect"
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Ref identifies a slot in a single compilation. The phantom field prevents
// a conversion between otherwise identical Ref[A] and Ref[B] structs.
type Ref[T any] struct {
	_       [0]*T
	graphID uint64
	slot    int
	nodeID  NodeID
}

func (r Ref[T]) NodeID() NodeID { return r.nodeID }

type binding struct {
	graphID uint64
	slot    int
	id      NodeID
	typ     reflect.Type
}

func (r Ref[T]) binding() binding {
	return binding{r.graphID, r.slot, r.nodeID, reflect.TypeFor[T]()}
}

// Dependency allows a node to declare a heterogeneous set of typed refs.
type Dependency interface {
	binding() binding
}

// WithDeps retains the graph, slot and expected type for Build. Bare IDs in
// Deps can also describe control edges and forward references.
func (s NodeSpec) WithDeps(refs ...Dependency) NodeSpec {
	s.Deps = slices.Clone(s.Deps)
	s.refs = slices.Clone(s.refs)
	for _, ref := range refs {
		b := ref.binding()
		s.Deps = append(s.Deps, b.id)
		s.refs = append(s.refs, b)
	}
	return s
}

func Add[T any](b *Builder, n Node[T]) Ref[T] {
	return register(b, n, OutputMaterialized)
}

func AddStream[S WakeableStream](b *Builder, n Node[S]) Ref[S] {
	return register(b, n, OutputStream)
}

func register[T any](b *Builder, n Node[T], mode OutputMode) Ref[T] {
	slot := b.add(n.Spec(), mode, reflect.TypeFor[T](), func(ctx context.Context, ec *ExecContext, in Inputs) (Result[any], error) {
		r, err := n.Run(ctx, ec, in)
		return Result[any]{Action: r.Action, Output: r.Output, JumpTo: r.JumpTo, Cost: r.Cost, Profile: r.Profile, SubTrace: r.SubTrace}, err
	})
	return Ref[T]{graphID: b.id, slot: slot, nodeID: b.nodes[slot].spec.ID}
}

// AddInput declares a materialized source whose value is bound by each Run.
// This lets a compiled pipeline accept different inputs concurrently.
func AddInput[T any](b *Builder, id NodeID) Ref[T] {
	slot := b.add(NodeSpec{ID: id}, OutputMaterialized, reflect.TypeFor[T](), nil)
	return Ref[T]{graphID: b.id, slot: slot, nodeID: id}
}

type InputValue struct {
	ref   binding
	value any
}

func (r Ref[T]) Bind(value T) InputValue {
	return InputValue{ref: r.binding(), value: value}
}

// Inputs is a consumer-local snapshot. An inactive edge has no readable
// value, even when the producer successfully published to another consumer.
type Inputs interface {
	graphID() uint64
	readEdge(slot int) (val any, ready bool, declared bool)
	isShared(slot int) bool
}

type edge struct {
	value  any
	ready  bool
	shared bool
}

type snapshot struct {
	id    uint64
	edges map[int]edge
}

func (s snapshot) graphID() uint64 { return s.id }

func (s snapshot) readEdge(slot int) (any, bool, bool) {
	e, ok := s.edges[slot]
	return e.value, e.ready, ok
}

func (s snapshot) isShared(slot int) bool { return s.edges[slot].shared }

func MustRead[T any](in Inputs, ref Ref[T]) (T, error) {
	val, ready, err := ReadOptional(in, ref)
	if err == nil && !ready {
		err = merr.WrapErrServiceInternalMsg("dag: inactive edge from %q", ref.nodeID)
	}
	return val, err
}

func ReadOptional[T any](in Inputs, ref Ref[T]) (val T, ready bool, err error) {
	if ref.graphID != in.graphID() {
		return val, false, merr.WrapErrServiceInternalMsg("dag: ref %q belongs to another graph", ref.nodeID)
	}
	raw, ready, declared := in.readEdge(ref.slot)
	if !declared {
		return val, false, merr.WrapErrServiceInternalMsg("dag: undeclared dependency %q", ref.nodeID)
	}
	if !ready || raw == nil { // A nil interface can be a legitimate ready value.
		return val, ready, nil
	}
	val, ok := raw.(T)
	if !ok {
		return val, false, merr.WrapErrServiceInternalMsg("dag: dependency %q has type %T, want %v", ref.nodeID, raw, reflect.TypeFor[T]())
	}
	return val, true, nil
}

func ReadExactlyOne[T any](in Inputs, refs ...Ref[T]) (val T, from NodeID, err error) {
	for _, ref := range refs {
		candidate, ready, err := ReadOptional(in, ref)
		if err != nil {
			return val, "", err
		}
		if ready {
			if from != "" {
				return val, "", merr.WrapErrServiceInternalMsg("dag: both %q and %q are active", from, ref.nodeID)
			}
			val, from = candidate, ref.nodeID
		}
	}
	if from == "" {
		return val, "", merr.WrapErrServiceInternalMsg("dag: no active input for exactly-one join")
	}
	return val, from, nil
}

// IsShared is a copy-on-write hint about direct consumers only. A bypass
// or materialized view can share underlying data with other graph values.
func IsShared[T any](in Inputs, ref Ref[T]) bool {
	return in.graphID() == ref.graphID && in.isShared(ref.slot)
}

type funcNode[T any] struct {
	spec NodeSpec
	fn   func(context.Context, *ExecContext, Inputs) (Result[T], error)
}

func NewFuncNode[T any](spec NodeSpec, fn func(context.Context, *ExecContext, Inputs) (Result[T], error)) Node[T] {
	return &funcNode[T]{spec: spec, fn: fn}
}

func (n *funcNode[T]) Spec() NodeSpec { return n.spec }

func (n *funcNode[T]) Run(ctx context.Context, ec *ExecContext, in Inputs) (Result[T], error) {
	return n.fn(ctx, ec, in)
}

func MergeExactlyOne[T any](spec NodeSpec, refs ...Ref[T]) Node[T] {
	refs = slices.Clone(refs)
	deps := make([]Dependency, len(refs))
	for i, ref := range refs {
		deps[i] = ref
	}
	spec.Join = JoinExactlyOne
	return NewFuncNode(spec.WithDeps(deps...), func(_ context.Context, _ *ExecContext, in Inputs) (Result[T], error) {
		val, _, err := ReadExactlyOne(in, refs...)
		return Continue(val), err
	})
}

// NestedQueryNode builds a child graph and its matching output ref for this
// invocation. Its cost is included once, only when the child succeeds.
func NestedQueryNode[Out any](spec NodeSpec, executor *Executor, build func(context.Context, Inputs) (*Graph, Ref[Out], error)) Node[Out] {
	return NewFuncNode(spec, func(ctx context.Context, _ *ExecContext, in Inputs) (Result[Out], error) {
		child, ref, err := build(ctx, in)
		if err != nil {
			return Result[Out]{}, err
		}
		result, err := executor.Run(ctx, child)
		if err != nil {
			return Result[Out]{}, err
		}
		out, err := MustRead(result, ref)
		return Result[Out]{Output: out, Cost: result.Cost, SubTrace: result.Trace}, err
	})
}
