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

package plan

import (
	"context"
	"strconv"

	"github.com/milvus-io/milvus/internal/util/function/highlight"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// LowerEnv owns runtime dependencies for one read binding. Builders receive
// optimized, read-only nodes and may be called concurrently by different runs.
// BuildSearchPlan encodes ScanOutputCols into the serialized expression plan.
type LowerEnv struct {
	Scanner frame.ScanRuntime
	// Nested scans use the same frame.StorageCostMerger as the outer run.
	Executor               *dag.Executor
	Binding                *frame.ReadBinding
	EnableReduceStream     bool
	ReduceStreamChunkBytes int
	MaxOutputSize          int64

	BuildSearchPlan func(opt, recall bool, scan *LogicalVectorScan) (frame.CompiledSearchPlan, error)
	CachedEmbedding *frame.PackedPlaceholder
	RequeryFunc     frame.RequeryFunc
	Analyzer        frame.AnalyzerRunner
	Semantic        *highlight.SemanticHighlight
	OnCompiled      func(*frame.ReadBinding, *internalpb.SearchRequest, []*planpb.QueryInfo)
	Recovery        *SearchRecovery
	Discarded       *frame.DiscardedSearchPages
	OnPackedSearch  func(*frame.SearchResponse)
	OnFallback      func(insufficient bool)
	OnRecall        func()
	OnReduced       func()
	TraceEnabled    bool
	OnTrace         func(context.Context, string, []dag.NodeID, []any)

	LookupQuery       func(context.Context, *LogicalLookup) (*frame.QueryResponse, error)
	BuildPackedSearch func(context.Context, *frame.PackedPlaceholder) (*LogicalGraph, LowerEnv, error)
	OptimizeContext   OptimizeContext
	pkValid           []bool // Original input positions for a compact search.

	BuildQueryPlan         func(scan *LogicalScalarScan, refVector []byte) (frame.CompiledQueryPlan, error)
	BuildLookupQueryPlan   func(*LogicalLookup) (frame.CompiledQueryPlan, error)
	ExtractCalcDistanceRef func(context.Context, *LogicalLookup, *frame.QueryBatch) ([]byte, error)
	OnCompleteShard        func(count, remote, total int64)
}

// LoweredGraph has no unbound inputs. Outputs follow LogicalGraph.Outputs in
// order. Exactly one reference per output is populated, including raw Delete.
type LoweredGraph struct {
	Graph   *dag.Graph
	Outputs []Output
}

type Output struct {
	Search dag.Ref[*frame.SearchResponse]
	Query  dag.Ref[*frame.QueryResponse]
	Delete dag.Ref[*frame.QueryBatch]
}

func (o Output) NodeID() dag.NodeID {
	if id := o.Search.NodeID(); id != "" {
		return id
	}
	if id := o.Query.NodeID(); id != "" {
		return id
	}
	return o.Delete.NodeID()
}

type lowerer struct {
	b      *dag.Builder
	env    LowerEnv
	prefix dag.NodeID
	// Shared CSE results are refs, never values from an earlier run.
	embeddings map[LogicalID]dag.Ref[*frame.PackedPlaceholder]
	lookups    map[LogicalID]dag.Ref[*frame.QueryResponse]
	vectors    map[LogicalID]dag.Ref[[]byte]
}

func (l lowerer) id(name string) dag.NodeID { return l.prefix + dag.NodeID(name) }

// A nil route means the caller supplied no override. Keep an explicit
// partition restriction from the compiled request or pinned read binding.
func (e LowerEnv) partitions(route, compiled []int64) []int64 {
	if route != nil {
		return route
	}
	if compiled != nil {
		return compiled
	}
	return e.Binding.PartitionIDs
}

// Lower translates an optimized logical graph. Only data-dependent subplans
// need an executor at this boundary.
func Lower(logical *LogicalGraph, env LowerEnv) (*LoweredGraph, error) {
	if err := logical.Validate(); err != nil {
		return nil, err
	}
	if env.Binding == nil {
		return nil, merr.WrapErrServiceInternalMsg("lowering requires a read binding")
	}
	l := lowerer{
		b: &dag.Builder{}, env: env,
		embeddings: make(map[LogicalID]dag.Ref[*frame.PackedPlaceholder]),
		lookups:    make(map[LogicalID]dag.Ref[*frame.QueryResponse]),
		vectors:    make(map[LogicalID]dag.Ref[[]byte]),
	}
	paths := logical.paths()
	out := &LoweredGraph{Outputs: make([]Output, len(logical.Outputs))}
	ids := make([]dag.NodeID, len(out.Outputs))
	for i, id := range logical.Outputs {
		p := paths[id]
		if len(ids) > 1 {
			l.prefix = dag.NodeID(strconv.Itoa(i) + "/")
			p.localizePushdown()
		}
		if p.project == nil {
			return nil, merr.WrapErrServiceInternalMsg("logical output %d requires a projection", id)
		}
		var err error
		o := &out.Outputs[i]
		switch {
		case p.project.IsSearch && p.lookup != nil && p.lookup.Purpose == LookupSearchByPK:
			o.Search, err = l.searchByPK(p.lookup)
		case env.Scanner == nil:
			return nil, merr.WrapErrServiceInternalMsg("lowering requires a scanner")
		case p.project.IsSearch && p.vector != nil && p.lookup == nil:
			o.Search, err = l.search(p)
		case !p.project.IsSearch && p.scalar != nil:
			*o, err = l.query(p)
		default:
			return nil, merr.WrapErrServiceInternalMsg("logical output %d does not match its scan", id)
		}
		if err != nil {
			return nil, err
		}
		ids[i] = o.NodeID()
	}
	graph, err := l.b.Build(ids...)
	if err != nil {
		return nil, err
	}
	out.Graph = graph
	return out, nil
}

func constant[T any](b *dag.Builder, id dag.NodeID, v T) dag.Ref[T] {
	return dag.Add(b, dag.NewFuncNode(dag.NodeSpec{ID: id, Kind: frame.KindControl}, func(context.Context, *dag.ExecContext, dag.Inputs) (dag.Result[T], error) {
		return dag.Continue(v), nil
	}))
}

func mapNode[I, O any](id dag.NodeID, input dag.Ref[I], fn func(I) O) dag.Node[O] {
	spec := dag.NodeSpec{ID: id, Kind: frame.KindShape}.WithDeps(input)
	return dag.NewFuncNode(spec, func(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[O], error) {
		v, err := dag.MustRead(in, input)
		if err != nil {
			return dag.Result[O]{}, err
		}
		return dag.Continue(fn(v)), nil
	})
}
