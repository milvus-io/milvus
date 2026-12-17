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

package nodes

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type SearchNodeSuite struct{ suite.Suite }

func TestSearchNodes(t *testing.T) { suite.Run(t, new(SearchNodeSuite)) }

func testSearchData(results []*milvuspb.SearchResults) []*schemapb.SearchResultData {
	data := make([]*schemapb.SearchResultData, len(results))
	for i, r := range results {
		data[i] = r.GetResults()
	}
	return data
}

func testSearchResultIDs(ids ...int64) *schemapb.IDs {
	return &schemapb.IDs{
		IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{Data: ids},
		},
	}
}

func testSearchResultStringIDs(ids ...string) *schemapb.IDs {
	return &schemapb.IDs{
		IdField: &schemapb.IDs_StrId{
			StrId: &schemapb.StringArray{Data: ids},
		},
	}
}

func searchData(ids []int64, scores []float32) *schemapb.SearchResultData {
	return &schemapb.SearchResultData{NumQueries: 1, TopK: int64(len(ids)), Topks: []int64{int64(len(ids))}, Ids: testSearchResultIDs(ids...), Scores: scores}
}

func searchFrame(data ...*schemapb.SearchResultData) *frame.SearchFrame {
	f := &frame.SearchFrame{Results: data}
	f.NQ = 1
	for _, d := range data {
		f.Scores = append(f.Scores, frame.ScoreInfo{MetricType: "IP"})
		f.AllSearchCount += d.GetAllSearchCount()
	}
	return f
}

func reduceBatch(t *testing.T, batch *frame.SearchBatch, spec frame.SearchReduceSpec) (*frame.SearchFrame, error) {
	t.Helper()
	var b dag.Builder
	input := dag.AddInput[*frame.SearchBatch](&b, "batch")
	out := dag.Add(&b, SearchReduceNode("reduce", input, spec))
	return run(t, &b, input.Bind(batch), out)
}

// A compiled suffix must never read an equally named slot from another
// attempt. Check both dependencies of the joins before any RPC or gather.
func TestSearchNodesRejectCrossGraphInputs(t *testing.T) {
	var b, other dag.Builder
	hits := dag.AddInput[*frame.SearchFrame](&b, "hits")
	foreign := dag.AddInput[*frame.SearchFrame](&other, "hits")
	fields := dag.AddInput[*frame.FieldBatch](&other, "fields")
	input, err := dag.NewExecutor(dag.ExecConfig{}).Run(t.Context(), graph(t, &b, hits.NodeID()), hits.Bind(searchFrame(searchData(nil, nil))))
	require.NoError(t, err)
	for _, node := range []dag.Node[*frame.SearchFrame]{
		SearchProjectNode("project", foreign, frame.SearchProjectSpec{Schema: schema()}),
		HighlightNode("highlight", foreign, frame.HighlightSpec{}),
		OrganizeFieldsNode("organize", foreign, fields, frame.OrganizeFieldsSpec{}),
		OrganizeFieldsNode("organize", hits, fields, frame.OrganizeFieldsSpec{}),
		HybridAssembleNode("assemble", foreign, hits, 0, false),
		HybridAssembleNode("assemble", hits, foreign, 0, false),
	} {
		_, err := node.Run(t.Context(), nil, input)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.ErrorContains(t, err, "another graph")
	}
	for _, node := range []dag.Node[*frame.FieldBatch]{
		RetainedRequeryNode("requery", foreign, nil, nil),
		ReducedFieldExtractFunc("fields", foreign),
	} {
		_, err := node.Run(t.Context(), nil, input)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.ErrorContains(t, err, "another graph")
	}
}

func TestSearchReduceOrdinaryAndHybrid(t *testing.T) {
	paramtable.Init()
	first := searchData([]int64{1, 3}, []float32{-1, -3})
	first.FieldsData = []*schemapb.FieldData{longs(101, 10, 30)}
	first.AllSearchCount = 10
	second := searchData([]int64{2, 4}, []float32{-2, -4})
	second.FieldsData = []*schemapb.FieldData{longs(101, 20, 40)}
	second.AllSearchCount = 20
	b := &frame.SearchBatch{
		ExecutionMeta: frame.ExecutionMeta{FeatureBits: 42, Plans: []frame.ShardPlan{}, ChannelSnapshots: map[string]uint64{"v": 7}},
		SearchLayout:  frame.SearchLayout{NQ: 1, TopK: 2, Offset: 1},
		Results:       []*internalpb.SearchResults{{ResultData: first}, {ResultData: second, MetricType: "L2"}},
	}
	spec := frame.SearchReduceSpec{Schema: schema(), PKType: schemapb.DataType_Int64, QueryInfos: []*planpb.QueryInfo{{}}}
	for _, offset := range []int64{0, 1} {
		spec.ReduceOffset = offset
		out, err := reduceBatch(t, b, spec)
		require.NoError(t, err)
		require.Equal(t, b.ExecutionMeta, out.ExecutionMeta)
		require.False(t, out.IsAdvanced)
		require.EqualValues(t, 30, out.AllSearchCount)
		require.Equal(t, []frame.ScoreInfo{{MetricType: "L2"}}, out.Scores)
		d := out.Results[0]
		require.Equal(t, []int64{1, 2}[offset:], d.GetIds().GetIntId().GetData())
		require.Equal(t, []float32{1, 2}[offset:], d.Scores)
		require.Equal(t, "val", d.FieldsData[0].FieldName)
		require.Equal(t, []int64{10, 20}[offset:], d.FieldsData[0].GetScalars().GetLongData().GetData())
	}
	// One sub-request still represents hybrid search. A single shard's fast
	// path must not change distances, group IDs or names in the upstream data.
	first.GroupByFieldValue = longs(0, 1, 3)
	original := proto.CloneOf(first)
	b.SubReqs = []*internalpb.SubSearchRequest{{Nq: 1, Topk: 2}}
	b.Results = []*internalpb.SearchResults{{}, {IsAdvanced: true, SubResults: []*internalpb.SubSearchResults{{MetricType: "L2", ResultData: first}}}}
	spec.QueryInfos[0].GroupByFieldIds = []int64{100}
	for _, rewritten := range []bool{false, true} {
		b.Scores = []frame.ScoreInfo{{ScoreRewritten: rewritten}}
		out, err := reduceBatch(t, b, spec)
		require.NoError(t, err)
		require.True(t, out.IsAdvanced)
		require.Equal(t, []frame.ScoreInfo{{MetricType: "L2", ScoreRewritten: rewritten}}, out.Scores)
		require.EqualValues(t, 10, out.AllSearchCount)
		require.True(t, proto.Equal(original, first))
		require.Equal(t, "pk", out.Results[0].GroupByFieldValues[0].GetFieldName())
		require.Equal(t, "val", out.Results[0].FieldsData[0].FieldName)
		if rewritten {
			require.Equal(t, []float32{-1, -3}, out.Results[0].Scores)
		} else {
			require.Equal(t, []float32{1, 3}, out.Results[0].Scores)
		}
	}
}

func TestSearchReduceHybridPathOrderAndEmpty(t *testing.T) {
	paramtable.Init()
	part := func(index, id int64, metric string, score float32) *internalpb.SubSearchResults {
		d := searchData([]int64{id}, []float32{score})
		d.AllSearchCount = id
		return &internalpb.SubSearchResults{ReqIndex: index, MetricType: metric, ResultData: d}
	}
	batch := &frame.SearchBatch{
		SearchLayout: frame.SearchLayout{SubReqs: []*internalpb.SubSearchRequest{{Nq: 1, Topk: 1}, {Nq: 1, Topk: 1}, {Nq: 2, Topk: 1}}},
		Results: []*internalpb.SearchResults{
			{IsAdvanced: true, SubResults: []*internalpb.SubSearchResults{part(1, 2, "L2", -2), part(0, 1, "IP", 1)}},
			{IsAdvanced: true, SubResults: []*internalpb.SubSearchResults{part(0, 3, "IP", 3), part(1, 4, "L2", -4)}},
		},
	}
	spec := frame.SearchReduceSpec{Schema: schema(), PKType: schemapb.DataType_Int64, QueryInfos: []*planpb.QueryInfo{{}, {}, {}}}
	f, err := reduceBatch(t, batch, spec)
	require.NoError(t, err)
	require.EqualValues(t, 10, f.AllSearchCount)
	require.Equal(t, []frame.ScoreInfo{{MetricType: "IP"}, {MetricType: "L2"}, {}}, f.Scores)
	require.Equal(t, []int64{3}, f.Results[0].Ids.GetIntId().Data)
	require.Equal(t, []int64{2}, f.Results[1].Ids.GetIntId().Data)
	require.Equal(t, []int64{0, 0}, f.Results[2].Topks)
	for _, invalid := range []int64{-1, 3} {
		batch.Results[0].SubResults[0].ReqIndex = invalid
		_, err := reduceBatch(t, batch, spec)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
}

func TestSearchReduceRejectsMalformedShard(t *testing.T) {
	paramtable.Init()
	batch := &frame.SearchBatch{SearchLayout: frame.SearchLayout{NQ: 1, TopK: 2}}
	spec := frame.SearchReduceSpec{PKType: schemapb.DataType_Int64}
	_, err := reduceBatch(t, batch, spec)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	spec.QueryInfos = []*planpb.QueryInfo{{}}
	for _, part := range []*internalpb.SearchResults{
		{SlicedBlob: []byte{0xff}},
		{ResultData: &schemapb.SearchResultData{NumQueries: 2, Topks: []int64{1, 2}}},
		{ResultData: searchData([]int64{1, 2}, []float32{1})},
		{ResultData: searchData([]int64{1}, []float32{1})},
	} {
		batch.Results = []*internalpb.SearchResults{part}
		_, err := reduceBatch(t, batch, spec)
		require.Error(t, err)
	}
}

func TestRegroupSelectedHits(t *testing.T) {
	data := searchData([]int64{1, 2, 1}, []float32{3, 2, 1})
	data.AllSearchCount = 17
	data.ElementIndices = &schemapb.LongArray{Data: []int64{2, 3, 4}}
	data.GroupByFieldValues = []*schemapb.FieldData{longs(100, 1, 2, 1)}
	data.FieldsData = []*schemapb.FieldData{longs(101, 10, 20, 30)}
	out, err := RegroupFinalSearchResult(data, []int64{100})
	require.NoError(t, err)
	require.Equal(t, []int64{1, 1, 2}, out.Ids.GetIntId().Data)
	require.Equal(t, []int64{2, 4, 3}, out.ElementIndices.Data)
	require.Equal(t, []int64{10, 30, 20}, out.FieldsData[0].GetScalars().GetLongData().Data)
	require.EqualValues(t, 17, out.AllSearchCount)
	_, err = RegroupFinalSearchResult(&schemapb.SearchResultData{}, []int64{100})
	require.NoError(t, err)
}

func searchEvent(t *testing.T, r *dag.RunResult, id dag.NodeID) dag.NodeTraceEvent {
	t.Helper()
	for _, event := range r.Trace.Events {
		if event.NodeID == id {
			return event
		}
	}
	t.Fatalf("missing trace event %s", id)
	return dag.NodeTraceEvent{}
}

func TestElementCollapseIdentityAndErrors(t *testing.T) {
	raw := searchData([]int64{7, 7, 9}, []float32{1, 3, 2})
	raw.ElementIndices = &schemapb.LongArray{Data: []int64{0, 1, 0}}
	raw.FieldsData = []*schemapb.FieldData{longs(101, 70, 71, 90)}
	raw.Distances = []float32{.1, .3, .2}
	raw.Recalls = []float32{.4, .6, .5}
	before := proto.Clone(raw)
	f := searchFrame(raw)
	f.IsAdvanced = true
	f.Scores[0] = frame.ScoreInfo{MetricType: "L2", ScoreRewritten: true}
	runCollapse := func(f *frame.SearchFrame, info frame.HybridSubSearchInfo) (*frame.SearchFrame, error) {
		var b dag.Builder
		in := dag.AddInput[*frame.SearchFrame](&b, "candidates")
		out := dag.Add(&b, ElementCollapseNode("collapse", in, []frame.HybridSubSearchInfo{info}))
		return run(t, &b, in.Bind(f), out)
	}
	same := frame.HybridSubSearchInfo{Kind: frame.HybridSubSearchStructElement, ParentStructFieldName: "items"}
	kept, err := runCollapse(f, same)
	require.NoError(t, err)
	require.Same(t, raw, kept.Results[0])
	// Rewritten L2 uses the larger value as representative. Equal document
	// averages retain first occurrence order.
	info := frame.HybridSubSearchInfo{Collapse: frame.ElementCollapseSpec{Strategy: frame.ElementCollapseAvg}}
	result, err := runCollapse(f, info)
	require.NoError(t, err)
	collapsed := result.Results[0]
	require.Equal(t, []int64{7, 9}, collapsed.Ids.GetIntId().Data)
	require.Equal(t, []float32{2, 2}, collapsed.Scores)
	require.Equal(t, []float32{.3, .2}, collapsed.Distances)
	require.Equal(t, []float32{.6, .5}, collapsed.Recalls)
	require.Equal(t, []int64{71, 90}, collapsed.FieldsData[0].GetScalars().GetLongData().Data)
	require.Nil(t, collapsed.ElementIndices)
	require.True(t, proto.Equal(before, raw))
	for _, tc := range []struct {
		name      string
		truncate  func(d *schemapb.SearchResultData)
		checkSame bool
	}{
		{"ids", func(d *schemapb.SearchResultData) { d.Ids = testSearchResultIDs(7) }, true},
		{"scores", func(d *schemapb.SearchResultData) { d.Scores = d.Scores[:1] }, false},
		{"element_indices", func(d *schemapb.SearchResultData) { d.ElementIndices.Data = d.ElementIndices.Data[:1] }, true},
		{"distances", func(d *schemapb.SearchResultData) { d.Distances = d.Distances[:1] }, false},
		{"recalls", func(d *schemapb.SearchResultData) { d.Recalls = d.Recalls[:1] }, false},
	} {
		d := proto.CloneOf(raw)
		tc.truncate(d)
		_, err = runCollapse(searchFrame(d), info)
		require.ErrorContains(t, err, tc.name+" length")
		if tc.checkSame {
			_, err = runCollapse(searchFrame(d), same)
			require.ErrorContains(t, err, tc.name+" length")
		}
	}
	f.Scores = nil
	_, err = runCollapse(f, info)
	require.ErrorContains(t, err, "score info length")
}

func TestSearchReduceTiesAndElementColumns(t *testing.T) {
	paramtable.Init()
	a := searchData([]int64{7, 8}, []float32{.9, .8})
	b := searchData([]int64{7, 9}, []float32{.9, .7})
	for i, d := range []*schemapb.SearchResultData{a, b} {
		d.NumQueries = 2
		d.TopK = 3
		d.Topks = []int64{2, 0}
		d.ElementIndices = &schemapb.LongArray{Data: []int64{int64(2 - i), int64(3 + i)}}
		d.FieldsData = []*schemapb.FieldData{longs(101, int64(72-i), int64(80+i*10))}
		d.GroupByFieldValues = []*schemapb.FieldData{longs(100, 7, int64(8+i)), longs(102, 70, int64(80+i*10))}
		d.AllSearchCount = 12
	}
	for _, groups := range [][]int64{nil, {100}, {100, 102}} {
		spec := frame.SearchReduceSpec{Schema: schema(), PKType: schemapb.DataType_Int64, ReduceOffset: 1, QueryInfos: []*planpb.QueryInfo{{GroupByFieldIds: groups, GroupSize: 2}}}
		batch := &frame.SearchBatch{SearchLayout: frame.SearchLayout{NQ: 2, TopK: 3}, Results: []*internalpb.SearchResults{{MetricType: "IP", ResultData: a}, {MetricType: "IP", ResultData: b}}}
		result, err := reduceBatch(t, batch, spec)
		require.NoError(t, err)
		got := result.Results[0]
		require.EqualValues(t, 24, result.AllSearchCount)
		require.Equal(t, []int64{2, 0}, got.Topks)
		if len(groups) == 0 {
			// The smaller element of PK 7 wins the tie and is removed by offset.
			require.Equal(t, []int64{2, 3}, got.GetElementIndices().GetData())
			require.Equal(t, []int64{72, 80}, got.FieldsData[0].GetScalars().GetLongData().GetData())
			continue
		}
		require.Equal(t, []int64{8, 9}, got.Ids.GetIntId().Data)
		require.Equal(t, []int64{3, 4}, got.GetElementIndices().GetData())
		require.Equal(t, []int64{80, 90}, got.FieldsData[0].GetScalars().GetLongData().GetData())
		require.Len(t, got.GroupByFieldValues, len(groups))
	}
	// Hybrid GroupBy forwards all candidates to the ranker in shard order.
	batch := &frame.SearchBatch{SearchLayout: frame.SearchLayout{SubReqs: []*internalpb.SubSearchRequest{{Nq: 2, Topk: 3}}}}
	for _, d := range []*schemapb.SearchResultData{a, b} {
		batch.Results = append(batch.Results, &internalpb.SearchResults{IsAdvanced: true, SubResults: []*internalpb.SubSearchResults{{MetricType: "IP", ResultData: d}}})
	}
	spec := frame.SearchReduceSpec{Schema: schema(), PKType: schemapb.DataType_Int64, QueryInfos: []*planpb.QueryInfo{{GroupByFieldIds: []int64{100}}}}
	result, err := reduceBatch(t, batch, spec)
	require.NoError(t, err)
	got := result.Results[0]
	require.Equal(t, []int64{4, 0}, got.Topks)
	require.Equal(t, []int64{2, 3, 1, 4}, got.GetElementIndices().GetData())
	require.Equal(t, []int64{72, 80, 71, 90}, got.FieldsData[0].GetScalars().GetLongData().GetData())
	require.Empty(t, a.FieldsData[0].GetFieldName())
}

func TestNamedColumnsAndOrderValidation(t *testing.T) {
	d := searchData([]int64{9, 8}, []float32{.9, .8})
	d.FieldsData = []*schemapb.FieldData{longs(101, 90, 80)}
	d.GroupByFieldValues = []*schemapb.FieldData{longs(100, 9, 8)}
	named := WithFieldNames(schema(), d)
	require.Equal(t, "val", named.FieldsData[0].FieldName)
	require.Equal(t, "pk", named.GroupByFieldValues[0].FieldName)
	require.Empty(t, d.FieldsData[0].FieldName)
	require.Empty(t, d.GroupByFieldValues[0].FieldName)
	require.Same(t, d.FieldsData[0].GetScalars().GetLongData(), named.FieldsData[0].GetScalars().GetLongData())
	again := WithFieldNames(schema(), named)
	require.Same(t, named.FieldsData[0], again.FieldsData[0])
	original := proto.Clone(named)
	var b dag.Builder
	in := dag.AddInput[*frame.SearchFrame](&b, "hits")
	out := dag.Add(&b, SearchOrderByNode("order", in, frame.OrderBySpec{
		Fields: []frame.OrderByField{{FieldName: "val", FieldID: 101, Ascending: true}}, Limit: 1,
	}))
	g := graph(t, &b, out.NodeID())
	exec := dag.NewExecutor(dag.ExecConfig{})
	f := searchFrame(named)
	res, err := exec.Run(t.Context(), g, in.Bind(f))
	require.NoError(t, err)
	sorted, err := dag.MustRead(res, out)
	require.NoError(t, err)
	require.Equal(t, []int64{8}, sorted.Results[0].Ids.GetIntId().Data)
	require.True(t, proto.Equal(original, named))
	f.IsAdvanced = true
	_, err = exec.Run(t.Context(), g, in.Bind(f))
	require.ErrorContains(t, err, "hybrid")
	f.IsAdvanced = false
	for _, topk := range []int64{-1, 1} {
		named.Topks = []int64{topk}
		_, err = exec.Run(t.Context(), g, in.Bind(f))
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
}
