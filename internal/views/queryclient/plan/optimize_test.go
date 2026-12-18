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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	searchagg "github.com/milvus-io/milvus/internal/util/searchutil/agg"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func optimize(t *testing.T, g *LogicalGraph) *LogicalGraph {
	t.Helper()
	before := g.Clone()
	out, err := Optimize(g, OptimizeContext{})
	require.NoError(t, err)
	require.NotSame(t, g, out)
	require.Equal(t, before, g)
	again, err := Optimize(out, OptimizeContext{})
	require.NoError(t, err)
	require.Equal(t, out.Explain(), again.Explain())
	require.Equal(t, out, again)
	return out
}

func TestDeadNodeAndCSE(t *testing.T) {
	var b LogicalBuilder
	lookup := LogicalLookup{Purpose: LookupSearchByPK, DBName: "db", CollectionName: "items", IDs: ids(1, 2), OutputFields: []string{"vec"}}
	dead := b.Add(lookup)
	b.Define("dead", dead)
	a := b.Add(lookup)
	lookup.IDs = ids(1, 2)
	dup := b.Add(lookup)
	b.Define("dup", dup)
	e1 := b.Add(LogicalEmbed{Input: a, CollectionID: 1, QueryFieldIDs: []int64{102}})
	e2 := b.Add(LogicalEmbed{Input: dup, CollectionID: 1, QueryFieldIDs: []int64{102}})
	b.Define("embed", e2)
	v1 := b.Add(LogicalVectorScan{Input: e1})
	v2 := b.Add(LogicalVectorScan{Input: e2})
	query := b.Add(LogicalScalarScan{Input: dup})
	e3 := b.Add(LogicalEmbed{Signature: "shared"})
	e4 := b.Add(LogicalEmbed{Signature: "shared"})
	e5 := b.Add(LogicalEmbed{})
	e6 := b.Add(LogicalEmbed{})
	e7 := b.Add(LogicalEmbed{Signature: "shared", SchemaVersion: 1})
	lookup.Username = "other"
	other := b.Add(lookup)
	g := optimize(t, build(t, &b, v1, v2, query, e3, e4, e5, e6, e7, other, dup))
	require.Equal(t, []LogicalID{v1, v2, query, e3, e3, e5, e6, e7, other, a}, g.Outputs)
	require.Equal(t, map[string]LogicalID{"dup": a, "embed": e1}, g.Named)
	require.Len(t, g.Nodes, 10)
	for _, id := range []LogicalID{v1, v2} {
		n, _ := g.Node(id)
		require.Equal(t, []LogicalID{e1}, n.Inputs())
	}
	n, _ := g.Node(query)
	require.Equal(t, []LogicalID{a}, n.Inputs())
	lookup.IDs = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"a b", "c"}}}}
	key := cseKey(&lookup)
	lookup.IDs.GetStrId().Data = []string{"a", "b c"}
	require.NotEqual(t, key, cseKey(&lookup))
}

type routeFunc func(context.Context, LogicalNode) ([]int64, [][]int64, error)

func (fn routeFunc) Route(ctx context.Context, n LogicalNode) ([]int64, [][]int64, error) {
	return fn(ctx, n)
}

func TestPartitionRouteAndPushdown(t *testing.T) {
	var b LogicalBuilder
	expr := &planpb.Expr{}
	scan := LogicalVectorScan{Offset: 3, Predicates: []*planpb.Expr{expr}}
	single := b.Add(scan)
	order := b.Add(LogicalSort{Input: single, IsSearch: true})
	scan.IsAdvanced = true
	scan.Predicates = append(scan.Predicates, &planpb.Expr{})
	hybrid := b.Add(scan)
	q := b.Add(LogicalScalarScan{Predicates: []*planpb.Expr{expr}})
	group := b.Add(LogicalGroupAgg{Input: q})
	sorted := b.Add(LogicalSort{Input: group})
	page := b.Add(LogicalSlice{Input: sorted})
	pct := b.Add(LogicalGroupAgg{Input: q, HasPercentile: true})
	pctOrder := b.Add(LogicalSort{Input: pct})
	plain := b.Add(LogicalGroupAgg{Input: q, EmitRawGroupLayout: true})
	g := build(t, &b, order, hybrid, page, pctOrder, plain)
	calls := 0
	ctx := OptimizeContext{Context: t.Context(), PartitionRouter: routeFunc(func(ctx context.Context, n LogicalNode) ([]int64, [][]int64, error) {
		require.Equal(t, t.Context(), ctx)
		calls++
		switch v := n.(type) {
		case *LogicalVectorScan:
			require.Same(t, expr, v.Predicates[0])
			if v.IsAdvanced {
				require.Len(t, v.Predicates, 2)
				return []int64{1, 2}, [][]int64{{1}, {2}}, nil
			}
		case *LogicalScalarScan:
			require.Same(t, expr, v.Predicates[0])
		}
		return []int64{7}, nil, nil
	}), SingleShardChecker: func(n LogicalNode) bool { return n.ID() != hybrid }}
	out, err := Optimize(g, ctx)
	require.NoError(t, err)
	require.Equal(t, 3, calls)
	p := out.paths()
	require.Zero(t, p[order].vector.ReduceOffset)
	require.Equal(t, []int64{7}, p[single].vector.PartitionIDs)
	require.True(t, p[single].vector.SingleShardComplete)
	require.EqualValues(t, 3, p[hybrid].vector.ReduceOffset)
	require.False(t, p[hybrid].vector.SingleShardComplete)
	require.Equal(t, [][]int64{{1}, {2}}, p[hybrid].vector.SubPartitionIDs)
	require.True(t, p[q].scalar.SingleShardComplete)
	require.Equal(t, []int64{7}, p[q].scalar.PartitionIDs)
	require.True(t, p[page].group.EmitRawGroupLayout)
	require.False(t, p[pctOrder].group.EmitRawGroupLayout)
	require.False(t, p[plain].group.EmitRawGroupLayout)
	require.Nil(t, g.paths()[single].vector.PartitionIDs)
	ctx.PartitionRouter = routeFunc(func(context.Context, LogicalNode) ([]int64, [][]int64, error) { return nil, nil, context.Canceled })
	for _, output := range []LogicalID{single, q} {
		_, err = Optimize(build(t, &b, output), ctx)
		require.ErrorIs(t, err, context.Canceled)
	}
}

func TestOptimizeRejectsIncompatiblePlans(t *testing.T) {
	var b LogicalBuilder
	hybrid := b.Add(LogicalVectorScan{IsAdvanced: true})
	bad := b.Add(LogicalSort{Input: hybrid, IsSearch: true})
	_, err := Optimize(build(t, &b, bad), OptimizeContext{})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "order_by is not supported for hybrid search")
	scan := b.Add(LogicalScalarScan{})
	for _, id := range []LogicalID{b.Add(LogicalGroupAgg{Input: scan}), b.Add(LogicalSort{Input: scan})} {
		pp := b.Add(LogicalPostProcess{Input: id})
		_, err = Optimize(build(t, &b, pp), OptimizeContext{})
		require.ErrorContains(t, err, "PostProcess requires a plain Query pipeline")
	}
	_, err = Optimize(nil, OptimizeContext{})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	v := b.Add(LogicalVectorScan{Schema: schema()})
	for _, id := range []LogicalID{
		b.Add(LogicalProject{Input: scan, IsSearch: true}),
		b.Add(LogicalProject{Input: v, IsSearch: true, RequiredFieldIDs: []int64{999}}),
		b.Add(LogicalScalarScan{Schema: schema(), OutputFieldIDs: []int64{999}}),
	} {
		_, err = Optimize(build(t, &b, id), OptimizeContext{})
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
}

type searchShape struct {
	name                                         string
	hybrid, rerank, requery, byField, order, agg bool
	mode                                         FetchMode
}

var searchShapes = []searchShape{
	{name: "Search"},
	{name: "SearchAgg", agg: true},
	{name: "SearchOrderBy", order: true, requery: true, mode: FetchRetainedAfterRerank},
	{name: "SearchRequery", requery: true, mode: FetchRetainedAfterRerank},
	{name: "SearchRerank", rerank: true, mode: FetchReducedExtract},
	{name: "SearchRerankRequery", rerank: true, requery: true, mode: FetchRetainedAfterRerank},
	{name: "Hybrid", hybrid: true, rerank: true, mode: FetchHybridAssemble},
	{name: "HybridRequery", hybrid: true, rerank: true, requery: true, mode: FetchRetainedAfterRerank},
	{name: "HybridRequeryAndRerankByFieldData", hybrid: true, rerank: true, requery: true, byField: true, mode: FetchRetainedBeforeRerank},
}

func searchGraph(t *testing.T, shape searchShape) *LogicalGraph {
	t.Helper()
	var b LogicalBuilder
	s := schema()
	embed := b.Add(LogicalEmbed{CollectionID: 42, SchemaVersion: 3, QueryFieldIDs: []int64{102}})
	info := &planpb.QueryInfo{Topk: 2, MetricType: "IP", QueryFieldId: 102, RoundDecimal: -1}
	scan := LogicalVectorScan{Input: embed, CollectionID: 42, Schema: s, TopK: 2, MetricType: "IP", IsAdvanced: shape.hybrid, AllowScanOutputFields: !shape.requery, QueryInfos: []*planpb.QueryInfo{info}}
	if shape.hybrid {
		scan.SubSearches = []frame.HybridSubSearchInfo{{}, {}}
		scan.QueryInfos = append(scan.QueryInfos, info)
	}
	if shape.agg {
		info.GroupByFieldId = 105
		info.GroupByFieldIds = []int64{105}
		info.GroupSize = 1
		scan.GroupByFieldIDs = []int64{105}
		scan.GroupSize = 1
	}
	input := b.Add(scan)
	if shape.agg {
		agg, err := searchagg.NewContext(1, []searchagg.LevelContext{{OwnFieldIDs: []int64{105}, Size: 2}}, nil, nil)
		require.NoError(t, err)
		input = b.Add(LogicalSearchAgg{Input: input, AggCtx: agg, Schema: s, RoundDecimal: -1})
	}
	if shape.hybrid {
		input = b.Add(LogicalCollapse{Input: input, SubSearches: scan.SubSearches})
	}
	if shape.rerank {
		rank := LogicalRerank{Input: input, IsHybrid: shape.hybrid, Spec: frame.RerankSpec{
			Schema: s, NQ: 1, Limit: 2, RoundDecimal: -1, LegacyParams: []*commonpb.KeyValuePair{{Key: "strategy", Value: "rrf"}, {Key: "params", Value: `{"k":60}`}},
		}}
		if shape.byField {
			rank.InputFieldIDs = []int64{104}
		}
		input = b.Add(rank)
	}
	if shape.order {
		input = b.Add(LogicalSort{Input: input, IsSearch: true, RequiredFieldIDs: []int64{104}, SearchOrder: frame.OrderBySpec{Fields: []frame.OrderByField{{FieldID: 104, FieldName: "rank", Ascending: true}}, Limit: 2}})
	}
	output := b.Add(LogicalProject{Input: input, IsSearch: true, HasWire: true, Schema: s, UserOutputFields: []string{"value"}, RequiredFieldIDs: []int64{101}, RoundDecimal: -1})
	return build(t, &b, output)
}

func TestSearchMaterialization(t *testing.T) {
	for _, tc := range searchShapes {
		t.Run(tc.name, func(t *testing.T) {
			g := optimize(t, searchGraph(t, tc))
			p := g.paths()[g.Outputs[0]]
			if tc.mode == "" {
				require.Nil(t, p.fetch)
			} else {
				require.Equal(t, tc.mode, p.fetch.Mode)
				require.Equal(t, tc.byField, p.fetch.ReuseAfterRerank)
				require.Equal(t, "value", p.fetch.Fields[0])
				if tc.byField {
					require.Equal(t, p.fetch.ID(), p.rank.FetchInput)
					require.Equal(t, p.collapse.ID(), p.rank.ScanInput)
					require.Equal(t, p.rank.ID(), p.project.Input)
				}
				if tc.order {
					require.Equal(t, p.fetch.ID(), p.order.Input)
				}
			}
			require.Equal(t, tc.agg, p.vector.IsAggregation)
			require.Equal(t, tc.agg, p.project.IsSearchAgg)
			if tc.agg || tc.requery {
				require.Nil(t, p.vector.ScanOutputCols)
			} else {
				require.Equal(t, p.project.KeepCols, p.vector.ScanOutputCols)
			}
		})
	}
}

func TestSearchFieldUnionAndPruning(t *testing.T) {
	var b LogicalBuilder
	s := schema()
	scan := b.Add(LogicalVectorScan{Schema: s})
	rank := b.Add(LogicalRerank{Input: scan, InputFieldIDs: []int64{104}})
	order := b.Add(LogicalSort{Input: rank, IsSearch: true, RequiredFields: []string{"category", "rank"}})
	h := b.Add(LogicalHighlight{Input: order, RequiredFieldIDs: []int64{103, 101}})
	output := b.Add(LogicalProject{Input: h, IsSearch: true, TranslatedOutputFields: []string{"value", "pk"}})
	g := optimize(t, build(t, &b, output))
	p := g.paths()[output]
	require.Equal(t, []string{"value", "text", "category", "rank"}, p.fetch.Fields)
	require.Equal(t, []int64{101, 103, 105, 104}, p.fetch.FieldIDs)
	require.Len(t, p.project.KeepCols, 2)
	require.Len(t, p.project.PruneCols, 3)
	require.Equal(t, "text", p.project.PruneCols[0].Name)
	require.Equal(t, FetchRetainedBeforeRerank, p.fetch.Mode)
	require.NotNil(t, p.fetch.Organize.PrimaryField)
	dynamic := schema()
	dynamic.Fields = append(dynamic.Fields, &schemapb.FieldSchema{FieldID: 106, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true})
	dynScan := b.Add(LogicalVectorScan{Schema: dynamic})
	dynOut := b.Add(LogicalProject{Input: dynScan, IsSearch: true, UserOutputFields: []string{"key"}})
	d := optimize(t, build(t, &b, dynOut)).paths()[dynOut]
	require.Equal(t, []string{"key"}, d.fetch.Fields)
	require.Equal(t, []int64{106}, d.fetch.FieldIDs)
	inline := b.Add(LogicalVectorScan{Schema: dynamic, AllowScanOutputFields: true})
	keys := b.Add(LogicalProject{Input: inline, IsSearch: true, UserOutputFields: []string{"color", "size"}})
	p = optimize(t, build(t, &b, keys)).paths()[keys]
	require.Len(t, p.project.KeepCols, 2)
	require.Equal(t, []ColRef{{FieldID: 106, Name: "$meta", DataType: schemapb.DataType_JSON}}, p.vector.ScanOutputCols)
}

func TestColumnResolutionWithSystemFields(t *testing.T) {
	s := schema()
	s.Fields = append(s.Fields, &schemapb.FieldSchema{Name: "RowID", FieldID: 0, DataType: schemapb.DataType_Int64})
	var b LogicalBuilder
	v := b.Add(LogicalVectorScan{Schema: s, AllowScanOutputFields: true})
	p := b.Add(LogicalProject{Input: v, IsSearch: true, UserOutputFields: []string{"value"}})
	out := optimize(t, build(t, &b, p))
	require.Equal(t, []ColRef{{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64}}, out.paths()[v].vector.ScanOutputCols)
	missing := b.Add(LogicalProject{Input: v, IsSearch: true, UserOutputFields: []string{"missing"}})
	_, err := Optimize(build(t, &b, missing), OptimizeContext{})
	require.ErrorContains(t, err, "unknown search field")
	require.Empty(t, LogicalEmbed{}.RequiredInputs())
}

func TestRetainedProjectionUsesInlineRerankColumns(t *testing.T) {
	var b LogicalBuilder
	scan := b.Add(LogicalVectorScan{Schema: schema(), RequireRetainedRead: true})
	rank := b.Add(LogicalRerank{Input: scan, ScanInput: scan, InputFieldIDs: []int64{104}})
	output := b.Add(LogicalProject{Input: rank, IsSearch: true, TranslatedOutputFields: []string{"value"}})
	g := optimize(t, build(t, &b, output))
	p := g.paths()[output]
	require.Equal(t, []ColRef{{FieldID: 104, Name: "rank", DataType: schemapb.DataType_Int64}}, p.vector.ScanOutputCols)
	require.Equal(t, FetchRetainedAfterRerank, p.fetch.Mode)
	require.Equal(t, []string{"value"}, p.fetch.Fields)
	require.Equal(t, p.rank.ID(), p.fetch.Input)
}
