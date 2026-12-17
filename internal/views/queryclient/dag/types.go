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

// Package dag executes immutable, typed dataflow graphs. A graph describes
// one attempt. All mutable scheduling and resource state belongs to the run.
package dag

import (
	"context"

	"go.opentelemetry.io/otel/trace"
)

type (
	NodeID   string
	NodeKind string
)

type OutputMode uint8

const (
	// OutputMaterialized publishes an immutable value owned by downstream
	// readers. Materialized outputs must not wrap a WakeableStream—including
	// inside interface-typed containers such as []any or map[string]any—because
	// the executor guards stream leakage by inspecting types without traversing
	// container elements at runtime, and closes all tracked streams when Run exits.
	OutputMaterialized OutputMode = iota
	OutputStream
)

type JoinPolicy uint8

// All joins wait for every dependency to settle. No active inputs means
// cascade skip, except for an unconditional (JoinAll) source.
const (
	JoinAll JoinPolicy = iota
	JoinAny
	JoinExactlyOne
)

type StepAction uint8

const (
	ActionContinue StepAction = iota
	ActionSkip                // Bypass work, publish a value on all edges at zero cost.
	ActionJump                // Publish only on the selected outgoing edges.
)

type NodeSpec struct {
	ID          NodeID
	Kind        NodeKind
	Deps        []NodeID
	Join        JoinPolicy
	OutputMode  OutputMode
	JumpTargets []NodeID
	refs        []binding
}

// A Node must be reentrant. Its configuration and published values, including
// any referenced slices, maps and messages, are read-only after publication.
type Node[T any] interface {
	Spec() NodeSpec
	Run(context.Context, *ExecContext, Inputs) (Result[T], error)
}

type Result[T any] struct {
	Action   StepAction
	Output   T
	JumpTo   []NodeID
	Cost     any
	Profile  *NodeProfile
	SubTrace *ExecutionTrace
}

// WithProfile attaches an immutable snapshot without changing routing or cost.
func (r Result[T]) WithProfile(profile NodeProfile) Result[T] {
	r.Profile = &profile
	return r
}

func Continue[T any](out T, cost ...any) Result[T] {
	r := Result[T]{Output: out}
	if len(cost) > 0 {
		r.Cost = cost[0]
	}
	return r
}

func Skip[T any](passthrough T) Result[T] {
	return Result[T]{Action: ActionSkip, Output: passthrough}
}

func Jump[T any](out T, targets ...NodeID) Result[T] {
	return JumpWithCost(out, nil, targets...)
}

func JumpWithCost[T any](out T, cost any, targets ...NodeID) Result[T] {
	return Result[T]{Action: ActionJump, Output: out, JumpTo: targets, Cost: cost}
}

// CostMerger folds a non-nil delta into an attempt-local total, initially nil.
// It must not modify a published delta, including the cost of a nested graph.
type CostMerger func(total, delta any) (any, error)

// Observer receives terminal events. Implementations must be concurrency-safe,
// non-blocking and must not panic or mutate the event's contents.
type Observer func(context.Context, NodeTraceEvent)

type ExecContext struct {
	Tracer       trace.Tracer
	TraceEnabled bool
	Observer     Observer
}

type ExecConfig struct {
	Tracer          trace.Tracer
	TraceEnabled    bool
	Observer        Observer
	CostMerger      CostMerger
	MaxNestingDepth int // Zero defaults to eight nested graphs below the root.
	PoolCap         int // Zero means unbounded.
}

// RunResult exposes materialized outputs in Build order and also implements
// Inputs, so a caller can read its selected outputs with MustRead.
type RunResult struct {
	snapshot
	Outputs []any
	Cost    any
	Trace   *ExecutionTrace
}
