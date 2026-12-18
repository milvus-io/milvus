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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/function/highlight"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	searchagg "github.com/milvus-io/milvus/internal/util/searchutil/agg"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func schema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{Name: "items", Version: 3, Fields: []*schemapb.FieldSchema{
		{Name: "pk", FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
		{Name: "value", FieldID: 101, DataType: schemapb.DataType_Int64},
		{Name: "vec", FieldID: 102, DataType: schemapb.DataType_FloatVector},
		{Name: "text", FieldID: 103, DataType: schemapb.DataType_VarChar},
		{Name: "rank", FieldID: 104, DataType: schemapb.DataType_Int64},
		{Name: "category", FieldID: 105, DataType: schemapb.DataType_Int64},
	}}
}

func ids(values ...int64) *schemapb.IDs {
	return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: values}}}
}

func build(t *testing.T, b *LogicalBuilder, outputs ...LogicalID) *LogicalGraph {
	t.Helper()
	g, err := b.Build(outputs...)
	require.NoError(t, err)
	return g
}

func TestLogicalGraph(t *testing.T) {
	var b LogicalBuilder
	s := schema()
	lookup := b.Add(LogicalLookup{Purpose: LookupSearchByPK, CollectionName: s.Name, IDs: ids(7), OutputFields: []string{"vec"}, PrimaryField: s.Fields[0]})
	embed := b.Add(LogicalEmbed{Input: lookup, QueryFieldIDs: []int64{102}, Signature: "private"})
	parts := []int64{4}
	v := b.Add(LogicalVectorScan{Input: embed, Schema: s, CollectionID: 42, SubPartitionIDs: [][]int64{parts}, Fallback: &FallbackPolicy{Enabled: true}, Recall: &RecallPolicy{Allowed: true}})
	parts[0] = 5
	collapse := b.Add(LogicalCollapse{Input: v})
	fields := b.Add(LogicalFetchFields{Input: collapse, SourceScan: v, Mode: FetchRetainedBeforeRerank, Fields: []string{"rank"}, FieldIDs: []int64{104}, Organize: frame.OrganizeFieldsSpec{Schema: s}})
	rank := b.Add(LogicalRerank{Input: fields, FetchInput: fields, ScanInput: collapse, InputFieldIDs: []int64{104}})
	order := b.Add(LogicalSort{Input: rank, IsSearch: true, SearchOrder: frame.OrderBySpec{Fields: []frame.OrderByField{{FieldID: 104, OutputFieldName: "rank"}}}})
	h := b.Add(LogicalHighlight{Input: order, Spec: frame.HighlightSpec{Tasks: []frame.HighlightTaskSpec{{
		HighlightTask: &querypb.HighlightTask{FieldName: "text", FieldId: 103}, AnalyzerNameFieldID: 105,
		PreTags: [][]byte{[]byte("<em>")}, PostTags: [][]byte{[]byte("</em>")},
	}}}})
	search := b.Add(LogicalProject{Input: h, IsSearch: true, SearchProject: frame.SearchProjectSpec{Output: &frame.SearchOutputSpec{UserOutputFields: []string{"value"}}}, Schema: s, TranslatedOutputFields: []string{"value"}})
	agg := b.Add(LogicalSearchAgg{Input: v, AggCtx: &searchagg.SearchAggregationContext{}})
	q := b.Add(LogicalScalarScan{Schema: s, OutputFieldIDs: []int64{101}, CalcDistanceOutputName: "distance"})
	group := b.Add(LogicalGroupAgg{Input: q, Spec: nodes.GroupSpec{Schema: s, GroupByFieldIDs: []int64{105}, Aggregates: []*planpb.Aggregate{{FieldId: 101}}}})
	sort := b.Add(LogicalSort{Input: group, QueryOrder: nodes.OrderSpec{Fields: []*orderby.OrderByField{{FieldID: 101, FieldName: "value"}}}})
	page := b.Add(LogicalSlice{Input: sort, Limit: 1})
	pp := b.Add(LogicalPostProcess{Input: q, Plan: &chain.QueryPostProcessPlan{Repr: &chain.ChainRepr{Info: chain.ChainReprInfo{RequiredInputs: []string{"value"}}}, Chain: &chain.FuncChain{}, OutputColumns: []string{"scaled"}}})
	b.Define("z", v)
	b.Define("a", lookup)
	g := build(t, &b, search, agg, page, pp)
	b.Define("unused", embed)
	require.Len(t, g.Named, 2)
	require.Equal(t, LogicalID(1), lookup)
	kinds := map[LogicalKind]bool{}
	for _, n := range g.Nodes {
		kinds[n.Kind()] = true
		require.Len(t, n.RequiredInputs(), len(n.Inputs()))
		require.NotEmpty(t, n.Explain())
	}
	require.Len(t, kinds, 14)
	require.Equal(t, []LogicalID{fields, collapse}, g.Nodes[rank-1].Inputs())
	require.Equal(t, []ColRef{{FieldID: 104}}, g.Nodes[rank-1].RequiredInputs()[0])
	require.Nil(t, g.Nodes[pp-1].(*LogicalPostProcess).Plan.Chain)
	require.Equal(t, "scaled", g.Nodes[pp-1].OutputSchema().Cols[0].Name)
	node, ok := g.Node(search)
	require.True(t, ok)
	require.True(t, node.OutputSchema().HasPK)
	require.True(t, node.OutputSchema().HasScore)
	require.Equal(t, "value", node.OutputSchema().Cols[0].Name)
	require.Equal(t, int64(101), node.OutputSchema().Cols[0].FieldID)
	_, ok = g.Node(0)
	require.False(t, ok)
	explain := g.Explain()
	require.NotContains(t, explain, "private")
	require.Less(t, strings.Index(explain, `define "a"`), strings.Index(explain, `define "z"`))
	clone := g.Clone()
	require.Equal(t, explain, clone.Explain())
	require.Equal(t, g, clone)
	clone.Nodes[v-1].(*LogicalVectorScan).SubPartitionIDs[0][0] = 9
	clone.Nodes[v-1].(*LogicalVectorScan).Fallback.Enabled = false
	clone.Nodes[sort-1].(*LogicalSort).QueryOrder.Fields[0].Ascending = true
	clone.Nodes[h-1].(*LogicalHighlight).Spec.Tasks[0].PreTags[0][1] = 'i'
	clone.Nodes[h-1].(*LogicalHighlight).Spec.Tasks[0].PostTags[0][2] = 'i'
	clone.Nodes[search-1].(*LogicalProject).SearchProject.Output.UserOutputFields[0] = "other"
	clone.Outputs[0] = 1
	delete(clone.Named, "z")
	require.Equal(t, int64(4), g.Nodes[v-1].(*LogicalVectorScan).SubPartitionIDs[0][0])
	require.False(t, g.Nodes[sort-1].(*LogicalSort).QueryOrder.Fields[0].Ascending)
	require.Equal(t, "<em>", string(g.Nodes[h-1].(*LogicalHighlight).Spec.Tasks[0].PreTags[0]))
	require.Equal(t, "</em>", string(g.Nodes[h-1].(*LogicalHighlight).Spec.Tasks[0].PostTags[0]))
	require.Equal(t, "value", node.(*LogicalProject).SearchProject.Output.UserOutputFields[0])
	require.Equal(t, explain, g.Explain())
}

func TestValidateLogicalGraph(t *testing.T) {
	a := LogicalLookup{}.WithID(1)
	b := LogicalEmbed{Input: 1}.WithID(2)
	for _, g := range []*LogicalGraph{
		nil,
		{},
		{Nodes: []LogicalNode{nil}, Outputs: []LogicalID{1}},
		{Nodes: []LogicalNode{(*LogicalLookup)(nil)}, Outputs: []LogicalID{1}},
		{Nodes: []LogicalNode{a.WithID(0)}, Outputs: []LogicalID{1}},
		{Nodes: []LogicalNode{a, a}, Outputs: []LogicalID{1}},
		{Nodes: []LogicalNode{b}, Outputs: []LogicalID{2}},
		{Nodes: []LogicalNode{LogicalEmbed{Input: 2}.WithID(1), b}, Outputs: []LogicalID{1}},
		{Nodes: []LogicalNode{a}, Outputs: []LogicalID{2}},
		{Nodes: []LogicalNode{a}, Outputs: []LogicalID{1}, Named: map[string]LogicalID{"gone": 2}},
	} {
		require.ErrorIs(t, g.Validate(), merr.ErrServiceInternal)
	}
	var builder LogicalBuilder
	id := builder.Add(LogicalVectorScan{})
	h := builder.Add(LogicalHighlight{Input: id, Spec: frame.HighlightSpec{Semantic: &highlight.SemanticHighlight{}}})
	_, err := builder.Build(h)
	require.ErrorContains(t, err, "LowerEnv")
	p := LogicalProject{Input: 1}
	p.QueryWire.OnReduced = func() {}
	require.ErrorContains(t, (&LogicalGraph{Nodes: []LogicalNode{a, p.WithID(2)}, Outputs: []LogicalID{2}}).Validate(), "LowerEnv")
	raw := LogicalPostProcess{Input: 1}.WithID(2).(*LogicalPostProcess)
	raw.Plan = &chain.QueryPostProcessPlan{Chain: &chain.FuncChain{}}
	require.ErrorContains(t, (&LogicalGraph{Nodes: []LogicalNode{a, raw}, Outputs: []LogicalID{2}}).Validate(), "static")
}
