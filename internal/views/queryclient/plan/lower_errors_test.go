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
	"math"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestLowerRequiresCompleteInputs(t *testing.T) {
	check := func(g *LogicalGraph, e LowerEnv, msg string) {
		t.Helper()
		out, err := Lower(g, e)
		require.Nil(t, out)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.ErrorContains(t, err, msg)
	}
	valid := testEnv()
	search := optimize(t, searchGraph(t, searchShape{}))
	check(nil, valid, "output")
	check(search, LowerEnv{}, "binding")
	check(search, LowerEnv{Binding: valid.Binding}, "scanner")
	var b LogicalBuilder
	q := b.Add(scalarScan())
	check(build(t, &b, q), valid, "projection")
	check(build(t, &b, b.Add(LogicalProject{Input: q, IsSearch: true})), valid, "match")
	check(optimize(t, searchGraph(t, searchShape{requery: true})), valid, "reader")
	check(pkSearchGraph(t, schema()), valid, "packed search")
	check(distanceQuery(t, true), valid, "reference lookup")
	check(policySearch(t, false, false), valid, "highlight")
	e := valid
	e.Executor = nil
	check(policySearch(t, true, false), e, "executor")
	short := policySearch(t, true, false)
	short.paths()[short.Outputs[0]].vector.Offset = 2
	check(short, valid, "positive")
	e.BuildSearchPlan = nil
	check(search, e, "builder")
	e.BuildSearchPlan = func(bool, bool, *LogicalVectorScan) (frame.CompiledSearchPlan, error) {
		return frame.CompiledSearchPlan{}, nil
	}
	check(search, e, "request")
	e.BuildSearchPlan = func(bool, bool, *LogicalVectorScan) (frame.CompiledSearchPlan, error) {
		return frame.CompiledSearchPlan{}, context.Canceled
	}
	_, err := Lower(search, e)
	require.ErrorIs(t, err, context.Canceled)
	e.BuildQueryPlan = nil
	check(distanceQuery(t, false), e, "builder")
	e.BuildQueryPlan = func(*LogicalScalarScan, []byte) (frame.CompiledQueryPlan, error) {
		return frame.CompiledQueryPlan{}, nil
	}
	check(distanceQuery(t, false), e, "request")
	post := b.Add(LogicalPostProcess{Input: q})
	check(build(t, &b, b.Add(queryProject(post))), valid, "PostProcess")
	post = b.Add(LogicalPostProcess{Input: q, Plan: &chain.QueryPostProcessPlan{Repr: &chain.ChainRepr{}}})
	_, err = Lower(build(t, &b, b.Add(queryProject(post))), valid)
	require.Error(t, err)
	group := b.Add(LogicalGroupAgg{Input: q, Spec: queryGroup(t, false)})
	sorted := b.Add(LogicalSort{Input: group, QueryOrder: nodes.OrderSpec{Fields: []*orderby.OrderByField{orderby.NewOrderByField(104, "rank", schemapb.DataType_Int64)}}})
	_, err = Lower(build(t, &b, b.Add(queryProject(sorted))), valid)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestMapNodeRejectsCrossGraphInput(t *testing.T) {
	var b, foreign dag.Builder
	x := constant(&b, "input", 1)
	g, err := b.Build(x.NodeID())
	require.NoError(t, err)
	run, err := dag.NewExecutor(dag.ExecConfig{}).Run(t.Context(), g)
	require.NoError(t, err)
	n := mapNode("map", constant(&foreign, "input", 1), func(i int) int { return i })
	_, err = n.Run(t.Context(), nil, run)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestPackedSearchBuildErrors(t *testing.T) {
	env := testEnv()
	ctx := t.Context()
	packed := &frame.PackedPlaceholder{}
	env.BuildPackedSearch = func(context.Context, *frame.PackedPlaceholder) (*LogicalGraph, LowerEnv, error) {
		return nil, LowerEnv{}, context.Canceled
	}
	_, _, err := env.packedSearch(ctx, packed)
	require.ErrorIs(t, err, context.Canceled)
	var missing LogicalBuilder
	invalid := build(t, &missing, missing.Add(LogicalEmbed{}))
	for _, inner := range []*LogicalGraph{nil, invalid, distanceQuery(t, false)} {
		env.BuildPackedSearch = func(context.Context, *frame.PackedPlaceholder) (*LogicalGraph, LowerEnv, error) {
			return inner, testEnv(), nil
		}
		_, _, err = env.packedSearch(ctx, packed)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
	g := pkSearchGraph(t, env.Binding.ReadSchema)
	env.LookupQuery = func(context.Context, *LogicalLookup) (*frame.QueryResponse, error) {
		return nil, merr.ErrServiceRateLimit
	}
	_, err = env.Executor.Run(ctx, lower(t, g, env).Graph)
	require.ErrorIs(t, err, merr.ErrServiceRateLimit)
	env.LookupQuery = func(context.Context, *LogicalLookup) (*frame.QueryResponse, error) {
		return pkRows(env.Binding, true), nil
	}
	ctx, usage := querymeter.WithSearchUsage(ctx)
	require.NoError(t, usage.AddRead(&internalpb.QueryReadUsage{DataBytes: math.MaxUint64}))
	_, err = env.Executor.Run(ctx, lower(t, g, env).Graph)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestReferenceFailuresStopMainQuery(t *testing.T) {
	env := testEnv()
	g := distanceQuery(t, true)
	env.ExtractCalcDistanceRef = func(context.Context, *LogicalLookup, *frame.QueryBatch) ([]byte, error) {
		return nil, merr.ErrServiceRateLimit
	}
	env.BuildLookupQueryPlan = func(*LogicalLookup) (frame.CompiledQueryPlan, error) {
		return frame.CompiledQueryPlan{}, context.Canceled
	}
	_, err := Lower(g, env)
	require.ErrorIs(t, err, context.Canceled)
	env.BuildLookupQueryPlan = func(*LogicalLookup) (frame.CompiledQueryPlan, error) { return frame.CompiledQueryPlan{}, nil }
	_, err = Lower(g, env)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	env.BuildLookupQueryPlan = func(*LogicalLookup) (frame.CompiledQueryPlan, error) {
		return frame.CompiledQueryPlan{Request: &internalpb.RetrieveRequest{}}, nil
	}
	scanned := mockey.Mock((*scanRuntime).QueryBatch).Return([]*internalpb.RetrieveResults{queryRows()}, nil, nil).Build()
	defer scanned.UnPatch()
	_, err = env.Executor.Run(t.Context(), lower(t, g, env).Graph)
	require.ErrorIs(t, err, merr.ErrServiceRateLimit)
	require.Equal(t, 1, scanned.Times())
	env.ExtractCalcDistanceRef = func(context.Context, *LogicalLookup, *frame.QueryBatch) ([]byte, error) { return []byte{7}, nil }
	env.BuildQueryPlan = func(*LogicalScalarScan, []byte) (frame.CompiledQueryPlan, error) {
		return frame.CompiledQueryPlan{}, context.Canceled
	}
	_, err = env.Executor.Run(t.Context(), lower(t, g, env).Graph)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 2, scanned.Times())
}

func TestFallbackCompileFailure(t *testing.T) {
	env := testEnv()
	env.Analyzer = &analyzer{}
	buildPlan := env.BuildSearchPlan
	env.BuildSearchPlan = func(opt, recall bool, s *LogicalVectorScan) (frame.CompiledSearchPlan, error) {
		if !opt {
			return frame.CompiledSearchPlan{}, context.Canceled
		}
		return buildPlan(opt, recall, s)
	}
	var notifications []bool
	env.OnFallback = func(short bool) { notifications = append(notifications, short) }
	row := searchRows(1)
	row.IsTopkReduce = true
	row.SearchReadUsage = &internalpb.QueryReadUsage{}
	defer mockey.Mock((*scanRuntime).SearchBatch).Return([]*internalpb.SearchResults{row}, nil, nil).Build().UnPatch()
	_, err := env.Executor.Run(t.Context(), lower(t, policySearch(t, true, true), env).Graph)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, []bool{false}, notifications)
}

func TestNestedSearchRejectsIncompatibleCostMerger(t *testing.T) {
	e := testEnv()
	e.Executor = dag.NewExecutor(dag.ExecConfig{CostMerger: func(_, _ any) (any, error) { return 1, nil }})
	g := searchGraph(t, searchShape{})
	g.paths()[g.Outputs[0]].vector.Fallback = &FallbackPolicy{Enabled: true}
	defer mockey.Mock((*scanRuntime).SearchBatch).Return([]*internalpb.SearchResults{searchRows(1, 2)}, nil, nil).Build().UnPatch()
	_, err := e.Executor.Run(t.Context(), lower(t, g, e).Graph)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "storage cost")
}

func TestRetainedReadRejectsUnalignedFields(t *testing.T) {
	env := testEnv()
	g := searchGraph(t, searchShape{requery: true})
	defer mockey.Mock((*scanRuntime).SearchBatch).Return([]*internalpb.SearchResults{searchRows(1, 2)}, []frame.ShardPlan{}, nil).Build().UnPatch()
	env.RequeryFunc = func(context.Context, frame.ExecutionMeta, *schemapb.IDs, []string) (*frame.FieldBatch, segcore.StorageCost, error) {
		return &frame.FieldBatch{IDs: ids(1, 2), RowMapping: []int{1}, Fields: []*schemapb.FieldData{longs(101, 7, 8)}}, segcore.StorageCost{}, nil
	}
	_, err := env.Executor.Run(t.Context(), lower(t, g, env).Graph)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "row mapping")
}
