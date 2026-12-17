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
	"sync/atomic"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var graphSequence atomic.Uint64

type runFunc func(context.Context, *ExecContext, Inputs) (Result[any], error)

type registration struct {
	spec NodeSpec
	mode OutputMode
	typ  reflect.Type
	run  runFunc // nil for a bound graph input
}

// Builder's zero value is ready for use. A successful Build consumes its
// registrations. The next compilation, even on this builder, gets a new ID.
type Builder struct {
	id    uint64
	nodes []registration
}

func (b *Builder) add(spec NodeSpec, mode OutputMode, typ reflect.Type, run runFunc) int {
	if b.id == 0 {
		b.id = graphSequence.Add(1)
	}
	spec.Deps = slices.Clone(spec.Deps)
	spec.JumpTargets = slices.Clone(spec.JumpTargets)
	spec.refs = slices.Clone(spec.refs)
	slot := len(b.nodes)
	b.nodes = append(b.nodes, registration{spec, mode, typ, run})
	return slot
}

// Build resolves all declarations first, then checks topology and ownership
// only on the subgraph needed to produce the requested outputs.
func (b *Builder) Build(outputs ...NodeID) (*Graph, error) {
	byID := make(map[NodeID]*vertex, len(b.nodes))
	for slot, reg := range b.nodes {
		id := reg.spec.ID
		if id == "" || byID[id] != nil {
			return nil, merr.WrapErrServiceInternalMsg("dag: empty or duplicate node ID %q", id)
		}
		if reg.spec.Join > JoinExactlyOne || reg.spec.OutputMode != reg.mode {
			return nil, merr.WrapErrServiceInternalMsg("dag: invalid join or output mode for %q", id)
		}
		if reg.mode == OutputMaterialized && containsStream(reg.typ) {
			return nil, merr.WrapErrServiceInternalMsg("dag: stream %q must use AddStream", id)
		}
		byID[id] = &vertex{registration: reg, slot: slot}
	}
	if len(outputs) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("dag: no outputs")
	}
	graph := &Graph{id: b.id}
	for _, id := range outputs {
		v := byID[id]
		if v == nil || v.output || v.mode != OutputMaterialized {
			return nil, merr.WrapErrServiceInternalMsg("dag: missing, duplicate or non-materialized output %q", id)
		}
		v.output = true
		graph.outputs = append(graph.outputs, v)
	}
	for _, reg := range b.nodes {
		if err := byID[reg.spec.ID].resolve(b.id, byID); err != nil {
			return nil, err
		}
	}
	if err := graph.compile(b.nodes, byID); err != nil {
		return nil, err
	}
	*b = Builder{}
	return graph, nil
}

func (v *vertex) resolve(graphID uint64, byID map[NodeID]*vertex) error {
	seen := make(map[NodeID]bool, len(v.spec.Deps))
	for _, id := range v.spec.Deps {
		dep := byID[id]
		if dep == nil || dep == v || seen[id] {
			return merr.WrapErrServiceInternalMsg("dag: node %q has invalid or duplicate dependency %q", v.spec.ID, id)
		}
		seen[id] = true
		v.deps = append(v.deps, dep)
	}
	for _, ref := range v.spec.refs {
		dep := byID[ref.id]
		if !seen[ref.id] || ref.graphID != graphID || ref.slot != dep.slot || ref.typ != dep.typ {
			return merr.WrapErrServiceInternalMsg("dag: invalid graph, slot or type for ref %q on %q", ref.id, v.spec.ID)
		}
	}
	return nil
}

func (g *Graph) compile(nodes []registration, byID map[NodeID]*vertex) error {
	// Reverse reachability. Keep registration order for independent roots
	// and siblings, and never attach a pruned consumer to a live producer.
	live := make([]bool, len(nodes))
	queue := slices.Clone(g.outputs)
	for _, v := range queue {
		live[v.slot] = true
	}
	for head := 0; head < len(queue); head++ {
		for _, dep := range queue[head].deps {
			if !live[dep.slot] {
				live[dep.slot] = true
				queue = append(queue, dep)
			}
		}
	}
	pending := make([]int, len(nodes))
	for slot, reg := range nodes {
		if !live[slot] {
			continue
		}
		v := byID[reg.spec.ID]
		pending[slot] = len(v.deps)
		if pending[slot] == 0 {
			g.nodes = append(g.nodes, v)
		}
		for _, dep := range v.deps {
			dep.out = append(dep.out, v)
		}
	}

	// Kahn's worklist becomes the immutable topological order. Slots remain
	// stable across pruning, while indices keep per-run storage compact.
	for i := 0; i < len(g.nodes); i++ {
		v := g.nodes[i]
		v.index = i
		for _, next := range v.out {
			pending[next.slot]--
			if pending[next.slot] == 0 {
				g.nodes = append(g.nodes, next)
			}
		}
	}
	if len(g.nodes) != len(queue) {
		return merr.WrapErrServiceInternalMsg("dag: cycle in reachable graph")
	}
	for _, v := range g.nodes {
		if err := v.validateTargets(); err != nil {
			return err
		}
		if v.mode == OutputStream && v.consumers() != 1 {
			return merr.WrapErrServiceInternalMsg("dag: stream %q must have exactly one consumer", v.spec.ID)
		}
		if v.run == nil {
			if g.inputs == nil {
				g.inputs = make(map[NodeID]*vertex)
			}
			g.inputs[v.spec.ID] = v
		}
	}
	return nil
}

func (v *vertex) validateTargets() error {
	if len(v.spec.JumpTargets) == 0 {
		return nil
	}
	v.targets = make(map[NodeID]bool, len(v.spec.JumpTargets))
	for _, next := range v.out {
		v.targets[next.spec.ID] = false
	}
	for _, id := range v.spec.JumpTargets {
		if declared, ok := v.targets[id]; !ok || declared {
			return merr.WrapErrServiceInternalMsg("dag: invalid or duplicate jump target %q on %q", id, v.spec.ID)
		}
		v.targets[id] = true
	}
	return nil
}
