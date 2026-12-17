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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func constant[T any](spec NodeSpec, value T) Node[T] {
	return NewFuncNode(spec, func(context.Context, *ExecContext, Inputs) (Result[T], error) {
		return Continue(value), nil
	})
}

func build(t *testing.T, b *Builder, outputs ...NodeID) *Graph {
	t.Helper()
	g, err := b.Build(outputs...)
	require.NoError(t, err)
	return g
}

func TestBuildValidation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		specs   []NodeSpec
		outputs []NodeID
		reason  string
	}{
		{"empty", nil, nil, "no outputs"},
		{"missing", nil, []NodeID{"a"}, "output"},
		{"duplicate output", []NodeSpec{{ID: "a"}}, []NodeID{"a", "a"}, "output"},
		{"empty node", []NodeSpec{{}}, nil, "node ID"},
		{"duplicate node", []NodeSpec{{ID: "a"}, {ID: "a"}}, nil, "node ID"},
		{"bad policy", []NodeSpec{{ID: "a", Join: 33}}, nil, "invalid join"},
		{"wrong registration", []NodeSpec{{ID: "a", OutputMode: OutputStream}}, nil, "output mode"},
		{"empty dependency", []NodeSpec{{ID: "a", Deps: []NodeID{""}}}, []NodeID{"a"}, "dependency"},
		{"missing dependency on dead node", []NodeSpec{{ID: "a"}, {ID: "b", Deps: []NodeID{"c"}}}, []NodeID{"a"}, "dependency"},
		{"duplicate dependency", []NodeSpec{{ID: "a"}, {ID: "b", Deps: []NodeID{"a", "a"}}}, []NodeID{"b"}, "dependency"},
		{"self edge", []NodeSpec{{ID: "a", Deps: []NodeID{"a"}}}, []NodeID{"a"}, "dependency"},
		{"cycle", []NodeSpec{{ID: "a", Deps: []NodeID{"b"}}, {ID: "b", Deps: []NodeID{"a"}}}, []NodeID{"b"}, "cycle"},
		{"pruned jump", []NodeSpec{{ID: "a", JumpTargets: []NodeID{"b"}}, {ID: "b", Deps: []NodeID{"a"}}}, []NodeID{"a"}, "jump target"},
		{"duplicate jump", []NodeSpec{{ID: "a", JumpTargets: []NodeID{"b", "b"}}, {ID: "b", Deps: []NodeID{"a"}}}, []NodeID{"b"}, "jump target"},
		{"jump to grandchild", []NodeSpec{{ID: "a", JumpTargets: []NodeID{"c"}}, {ID: "b", Deps: []NodeID{"a"}}, {ID: "c", Deps: []NodeID{"b"}}}, []NodeID{"c"}, "jump target"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b Builder
			for _, spec := range tc.specs {
				Add(&b, constant(spec, 42))
			}
			g, err := b.Build(tc.outputs...)
			require.Nil(t, g)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.ErrorContains(t, err, tc.reason)
		})
	}
}

func TestFrozenGraphAndRecompilation(t *testing.T) {
	var b Builder
	targets := []NodeID{"end"}
	first := Add(&b, constant(NodeSpec{ID: "source", Kind: "test", JumpTargets: targets}, 1))
	deps, outs := []NodeID{"source"}, []NodeID{"end", "source"}
	Add(&b, constant(NodeSpec{ID: "end", Deps: deps}, 2))
	Add(&b, constant(NodeSpec{ID: "pruned", Deps: []NodeID{"dead"}}, 0))
	Add(&b, constant(NodeSpec{ID: "dead", Deps: []NodeID{"pruned"}}, 0))
	g := build(t, &b, outs...)
	targets[0], deps[0], outs[0] = "wrong", "wrong", "wrong"
	require.Equal(t, "source (test) OutputMaterialized int JoinAll deps=[] jumps=[end] consumers=2\nend () OutputMaterialized int JoinAll deps=[source] jumps=[] consumers=1\noutputs: end source", g.Explain())
	e := NewExecutor(ExecConfig{})
	r, err := e.Run(t.Context(), g)
	require.NoError(t, err)
	require.Equal(t, []any{2, 1}, r.Outputs)
	v, err := MustRead(r, first)
	require.NoError(t, err)
	require.Equal(t, 1, v)
	second := Add(&b, constant(NodeSpec{ID: first.NodeID()}, 3))
	g2 := build(t, &b, second.NodeID())
	r, err = e.Run(t.Context(), g2)
	require.NoError(t, err)
	_, err = MustRead(r, first)
	require.ErrorContains(t, err, "another graph")
}

func TestTypedRefValidation(t *testing.T) {
	var foreign Builder
	stale := Add(&foreign, constant(NodeSpec{ID: "a"}, 1))
	for _, tc := range []string{"cross graph", "changed type", "changed slot", "undeclared"} {
		t.Run(tc, func(t *testing.T) {
			var b Builder
			local := Add(&b, constant(NodeSpec{ID: "a"}, 1))
			spec := NodeSpec{ID: "b"}.WithDeps(local)
			switch tc {
			case "cross graph":
				spec = NodeSpec{ID: "b"}.WithDeps(stale)
			case "changed type":
				spec.refs[0].typ = reflect.TypeFor[string]()
			case "changed slot":
				spec.refs[0].slot++
			case "undeclared":
				spec.Deps = nil
			}
			Add(&b, constant(spec, "data"))
			_, err := b.Build("b")
			require.ErrorContains(t, err, "ref")
		})
	}
}

func TestInputBindingAndNil(t *testing.T) {
	var b, other Builder
	arg := AddInput[any](&b, "a")
	otherArg := AddInput[any](&other, "a")
	ptr := AddInput[*string](&b, "b")
	out := Add(&b, NewFuncNode(NodeSpec{ID: "nil"}.WithDeps(arg, ptr), func(_ context.Context, _ *ExecContext, in Inputs) (Result[bool], error) {
		a, ready, err := ReadOptional(in, arg)
		if err != nil {
			return Result[bool]{}, err
		}
		b, err := MustRead(in, ptr)
		return Continue(ready && a == nil && b == nil), err
	}))
	g := build(t, &b, out.NodeID())
	e := NewExecutor(ExecConfig{})
	for _, args := range [][]InputValue{nil, {arg.Bind(nil), arg.Bind("duplicate")}, {otherArg.Bind(42), ptr.Bind(nil)}, {out.Bind(true), ptr.Bind(nil)}} {
		_, err := e.Run(t.Context(), g, args...)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
	result, err := e.Run(t.Context(), g, arg.Bind(nil), ptr.Bind(nil))
	require.NoError(t, err)
	require.Equal(t, []any{true}, result.Outputs)
	_, err = MustRead(result, ptr)
	require.ErrorContains(t, err, "undeclared")
}

func TestReadContracts(t *testing.T) {
	in := snapshot{id: 1, edges: map[int]edge{0: {value: 1, ready: true}, 1: {value: 2, ready: true}, 2: {}}}
	a := Ref[int]{graphID: 1, slot: 0, nodeID: "a"}
	b := Ref[int]{graphID: 1, slot: 1, nodeID: "b"}
	skipped := Ref[int]{graphID: 1, slot: 2, nodeID: "c"}
	_, err := MustRead(in, skipped)
	require.ErrorContains(t, err, "inactive edge")
	_, err = MustRead(in, Ref[string]{graphID: 1, slot: 0, nodeID: "a"})
	require.ErrorContains(t, err, "want string")
	_, _, err = ReadExactlyOne(in, a, b)
	require.ErrorContains(t, err, "both")
	_, _, err = ReadExactlyOne(in, skipped)
	require.ErrorContains(t, err, "no active")
	_, _, err = ReadExactlyOne(in, Ref[int]{graphID: 1, slot: 10})
	require.ErrorContains(t, err, "undeclared")
	value, from, err := ReadExactlyOne(in, skipped, b)
	require.NoError(t, err)
	require.Equal(t, 2, value)
	require.Equal(t, b.NodeID(), from)
}
