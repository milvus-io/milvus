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
	"cmp"
	"context"
	"slices"

	"github.com/apache/arrow/go/v17/arrow/memory"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (l lowerer) query(p path) (Output, error) {
	if l.env.BuildQueryPlan == nil {
		return Output{}, merr.WrapErrServiceInternalMsg("missing query plan builder")
	}
	if p.lookup == nil {
		return l.queryBody(p, nil)
	}
	if p.lookup.Purpose != LookupCalcDistanceRef || p.project.IsDelete || l.env.Executor == nil || l.env.BuildLookupQueryPlan == nil || l.env.ExtractCalcDistanceRef == nil {
		return Output{}, merr.WrapErrServiceInternalMsg("invalid calc_distance reference lookup or missing runtime")
	}
	ref, err := l.referenceVector(p.lookup)
	if err != nil {
		return Output{}, err
	}
	spec := dag.NodeSpec{ID: l.id("main_query"), Kind: frame.KindControl}.WithDeps(ref)
	main := dag.Add(l.b, dag.NestedQueryNode(spec, l.env.Executor, func(_ context.Context, in dag.Inputs) (*dag.Graph, dag.Ref[*frame.QueryResponse], error) {
		vector, err := dag.MustRead(in, ref)
		if err != nil {
			return nil, dag.Ref[*frame.QueryResponse]{}, err
		}
		child := lowerer{b: &dag.Builder{}, env: l.env}
		out, err := child.queryBody(p, vector)
		if err != nil {
			return nil, out.Query, err
		}
		g, err := child.b.Build(out.NodeID())
		return g, out.Query, err
	}))
	return Output{Query: main}, nil
}

func (l lowerer) referenceVector(lookup *LogicalLookup) (dag.Ref[[]byte], error) {
	if ref, ok := l.vectors[lookup.ID()]; ok {
		return ref, nil
	}
	plan, err := l.env.BuildLookupQueryPlan(lookup)
	if err != nil {
		return dag.Ref[[]byte]{}, err
	}
	if plan.Request == nil {
		return dag.Ref[[]byte]{}, merr.WrapErrServiceInternalMsg("missing reference lookup request")
	}
	plan.Binding = l.env.Binding
	plan.Request = proto.CloneOf(plan.Request)
	plan.Request.PartitionIDs = l.env.partitions(nil, plan.Request.PartitionIDs)
	plan.Request.CollectQueryReadUsage = lookup.CollectReadUsage
	batch := l.queryScan("ref_lookup", plan, false)
	spec := dag.NodeSpec{ID: l.id("extract_ref"), Kind: frame.KindCompute}.WithDeps(batch)
	ref := dag.Add(l.b, dag.NewFuncNode(spec, func(ctx context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[[]byte], error) {
		b, err := dag.MustRead(in, batch)
		if err != nil {
			return dag.Result[[]byte]{}, err
		}
		v, err := l.env.ExtractCalcDistanceRef(ctx, lookup, b)
		return dag.Continue(v), err
	}))
	l.vectors[lookup.ID()] = ref
	return ref, nil
}

func (l lowerer) queryScan(name string, plan frame.CompiledQueryPlan, batchOnly bool) dag.Ref[*frame.QueryBatch] {
	plan.MaxOutputSize = cmp.Or(l.env.MaxOutputSize, plan.MaxOutputSize)
	plan.ReduceStreamChunkBytes = cmp.Or(l.env.ReduceStreamChunkBytes, plan.ReduceStreamChunkBytes)
	scan := nodes.BatchQueryScanNode{ID: l.id(name), Plan: plan, Scanner: l.env.Scanner}
	if l.env.EnableReduceStream && !batchOnly && !plan.Request.GetCollectQueryReadUsage() && plan.Binding.RetainedPlans == nil {
		return dag.Add(l.b, nodes.StreamQueryNode(scan))
	}
	return dag.Add(l.b, scan)
}

func (l lowerer) queryBody(p path, vector []byte) (Output, error) {
	s, project := p.scalar, p.project
	plan, err := l.env.BuildQueryPlan(s, vector)
	if err != nil {
		return Output{}, err
	}
	if plan.Request == nil {
		return Output{}, merr.WrapErrServiceInternalMsg("missing query request")
	}
	plan.Binding, plan.Purpose, plan.Public = l.env.Binding, s.Purpose, s.Public
	plan.Request = proto.CloneOf(plan.Request)
	plan.Request.CollectQueryReadUsage = s.CollectReadUsage
	plan.Request.PartitionIDs = l.env.partitions(s.PartitionIDs, plan.Request.PartitionIDs)
	percentile := p.group != nil && p.group.HasPercentile
	complete := s.RequireComplete || project.IsDelete
	batch := l.queryScan("query_scan", plan, s.HasRetainedPlans || complete || percentile)
	if complete {
		check := nodes.RequireCompleteBatchNode{ID: l.id("complete"), Input: batch, Purpose: s.CompletePurpose}
		if notify := l.env.OnCompleteShard; notify != nil {
			check.OnCompleteShard = func(count, _, _ int64) { notify(count) }
		}
		batch = dag.Add(l.b, check)
		if project.IsDelete {
			return Output{Delete: batch}, nil
		}
	}
	wire := project.QueryWire
	wire.OnReduced = l.env.OnReduced
	if wire.OutputFieldIDs == nil {
		wire.OutputFieldIDs = project.OutputFieldIDs
	}
	if name := s.CalcDistanceOutputName; name != "" {
		wire.CalcDistanceOutputName = name
		if !slices.Contains(wire.OutputFieldIDs, common.CalcDistanceFieldID) {
			wire.OutputFieldIDs = append(slices.Clone(wire.OutputFieldIDs), common.CalcDistanceFieldID)
		}
	}
	if p.post != nil {
		wire.MaxOutputSize = cmp.Or(wire.MaxOutputSize, l.env.MaxOutputSize, plan.MaxOutputSize)
	}
	reduced, err := l.reduceQuery(p, batch, wire.OutputFieldIDs)
	if err != nil {
		return Output{}, err
	}
	result := dag.Add(l.b, nodes.QueryWireFinalizeNode{ID: l.id("query_wire"), Input: reduced, Wire: wire})
	return Output{Query: result}, nil
}

func (l lowerer) reduceQuery(p path, batch dag.Ref[*frame.QueryBatch], outputs []int64) (dag.Ref[*frame.QueryFrame], error) {
	var out dag.Ref[*frame.QueryFrame]
	s, project := p.scalar, p.project
	schema := cmp.Or(s.Schema, project.Schema, l.env.Binding.ReadSchema)
	var order nodes.OrderSpec
	if p.order != nil {
		order = p.order.QueryOrder
	}
	if group := p.group; group != nil {
		spec := group.Spec
		spec.Schema = cmp.Or(spec.Schema, schema)
		spec.OutputMap = cmp.Or(spec.OutputMap, project.OutputMap)
		if p.order == nil {
			order = group.Order
		}
		if len(order.Fields) > 0 && order.Positions == nil {
			positions, err := queryutil.ComputeGroupByOrderPositions(order.Fields, spec.GroupByFieldIDs, spec.Aggregates)
			if err != nil {
				return out, err
			}
			order.Positions = positions
		}
		if group.HasPercentile {
			// Rescan state is paged together with its groups. Do not sort or slice a
			// second time after the retained candidate read.
			return dag.Add(l.b, nodes.QueryPercentileAggNode(l.id(queryutil.OpReduceByGroups), batch, spec, order, group.Limit, group.Offset, l.env.Scanner)), nil
		}
		out = dag.Add(l.b, nodes.QueryGroupAggNode(l.id(queryutil.OpReduceByGroups), batch, spec, group.EmitRawGroupLayout))
	} else {
		merge := nodes.MergeSpec{Mode: frame.QueryPlain, Schema: schema, ReduceType: s.ReduceType, Limit: s.Limit, Offset: s.Offset}
		name := queryutil.OpReduceByPK
		if p.order != nil {
			name = queryutil.OpConcatAndCheckPK
			merge.Mode = frame.QueryOrderBy
		} else if p.page != nil {
			// An explicit slice owns the page even on a plain query.
			merge.Limit, merge.Offset = -1, 0
		}
		out = dag.Add(l.b, nodes.QueryMergeNode(l.id(name), batch, merge))
	}
	if p.order != nil {
		out = dag.Add(l.b, nodes.QueryOrderByNode(l.id(queryutil.OpOrderByLimit), out, order, p.order.TopK))
	}
	if p.page != nil {
		out = dag.Add(l.b, nodes.QuerySliceNode(l.id(queryutil.OpSlice), out, p.page.Limit, p.page.Offset))
	}
	if project.QueryRemap {
		out = dag.Add(l.b, nodes.QueryRemapNode(l.id(queryutil.OpRemap), out, outputs, project.OutputMap))
	}
	if project.ComplementFields {
		out = dag.Add(l.b, nodes.QueryComplementFieldsNode(l.id("complement_fields"), out, schema))
	}
	if p.post != nil {
		pp := copyValue(p.post.Plan)
		if pp == nil || pp.Repr == nil {
			return out, merr.WrapErrServiceInternalMsg("missing PostProcess chain")
		}
		fc, err := chain.FuncChainFromRepr(pp.Repr, memory.DefaultAllocator)
		if err != nil {
			return out, err
		}
		pp.Chain = fc
		out = dag.Add(l.b, nodes.QueryPostProcessNode(l.id("post_process"), out, pp))
	}
	return out, nil
}
