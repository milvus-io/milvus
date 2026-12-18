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

	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	chaintypes "github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func runRanking(t *testing.T, f *frame.SearchFrame, spec frame.RerankSpec) (*frame.SearchFrame, error) {
	t.Helper()
	var b dag.Builder
	in := dag.AddInput[*frame.SearchFrame](&b, "reduced")
	build := ScoreRerankNode
	if spec.Chain != nil {
		build = FunctionChainNode
	}
	output := dag.Add(&b, build("rank", in, spec))
	return run(t, &b, in.Bind(f), output)
}

func TestFunctionChainWindow(t *testing.T) {
	paramtable.Init()
	data := searchData([]int64{7, 7, 2}, []float32{.9, .8, .7})
	data.ElementIndices = &schemapb.LongArray{Data: []int64{1, 0, 2}}
	data.AllSearchCount = 99
	original := proto.Clone(data)
	limit := chain.OperatorRepr{
		Type: chaintypes.OpTypeLimit,
		Params: map[string]*schemapb.FunctionParamValue{
			"limit": {Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 2}},
		},
	}
	for _, tc := range []struct {
		name       string
		advanced   bool
		ops        []chain.OperatorRepr
		first, end int
	}{
		{"ordinary already windowed", false, nil, 0, 3},
		{"one hybrid path inherits offset", true, nil, 1, 2},
		{"explicit limit owns window", true, []chain.OperatorRepr{limit}, 0, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := searchFrame(data)
			f.IsAdvanced = tc.advanced
			spec := frame.RerankSpec{NQ: 1, Limit: 1, Offset: 1, Chain: &chain.ChainRepr{Stage: chaintypes.StageL2Rerank, Operators: tc.ops}}
			out, err := runRanking(t, f, spec)
			require.NoError(t, err)
			require.Equal(t, frame.SearchFused, out.Mode)
			require.Len(t, out.Results, 1)
			d := out.Results[0]
			require.Equal(t, data.AllSearchCount, d.AllSearchCount)
			require.Equal(t, data.GetIds().GetIntId().GetData()[tc.first:tc.end], d.GetIds().GetIntId().GetData())
			require.Equal(t, data.Scores[tc.first:tc.end], d.Scores)
			require.Equal(t, data.ElementIndices.Data[tc.first:tc.end], d.GetElementIndices().GetData())
			require.True(t, proto.Equal(original, data))
		})
	}
}

func TestFunctionChainGroupScorer(t *testing.T) {
	paramtable.Init()
	d := searchData([]int64{1, 2, 3}, []float32{.9, .7, .6})
	groups := longs(101, 10, 20, 20)
	groups.FieldName = "val"
	d.GroupByFieldValues = []*schemapb.FieldData{groups}
	original := proto.Clone(d)
	for _, tc := range []struct {
		scorer string
		ids    []int64
		values []int64
	}{
		{"max", []int64{1}, []int64{10}},
		{"avg", []int64{1}, []int64{10}},
		{"sum", []int64{2, 3}, []int64{20, 20}},
	} {
		op := chain.OperatorRepr{Type: chaintypes.OpTypeGroupBy, Params: map[string]*schemapb.FunctionParamValue{
			"field":      {Value: &schemapb.FunctionParamValue_StringValue{StringValue: "val"}},
			"scorer":     {Value: &schemapb.FunctionParamValue_StringValue{StringValue: tc.scorer}},
			"group_size": {Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 2}},
			"limit":      {Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 1}},
		}}
		spec := frame.RerankSpec{
			NQ: 1, GroupByField: "val", GroupSize: 2,
			Chain: &chain.ChainRepr{Stage: chaintypes.StageL2Rerank, Operators: []chain.OperatorRepr{op}},
		}
		result, err := runRanking(t, searchFrame(d), spec)
		require.NoError(t, err)
		out := result.Results[0]
		require.Equal(t, tc.ids, out.GetIds().GetIntId().GetData())
		require.Len(t, out.GroupByFieldValues, 1)
		require.Equal(t, tc.values, out.GroupByFieldValues[0].GetScalars().GetLongData().GetData())
		require.True(t, proto.Equal(original, d))
	}
}

func TestScoreRerankFusion(t *testing.T) {
	paramtable.Init()
	a := searchData([]int64{1, 2}, []float32{.9, .6})
	b := searchData([]int64{2, 3}, []float32{.8, .5})
	a.AllSearchCount, b.AllSearchCount = 7, 11
	f := searchFrame(a, b)
	f.IsAdvanced = true
	spec := frame.RerankSpec{NQ: 1, Limit: 2, RoundDecimal: -1, Schema: schema()}
	spec.LegacyParams = []*commonpb.KeyValuePair{{Key: "strategy", Value: "rrf"}, {Key: "params", Value: "{\"k\":60}"}}
	out, err := runRanking(t, f, spec)
	require.NoError(t, err)
	require.Equal(t, []int64{2, 1}, out.Results[0].GetIds().GetIntId().GetData())
	require.InDelta(t, 1.0/61+1.0/62, out.Results[0].Scores[0], 1e-7)
	require.EqualValues(t, 18, out.Results[0].AllSearchCount)
	require.Len(t, f.Results, 2)
	spec.LegacyParams = []*commonpb.KeyValuePair{{Key: "strategy", Value: "weighted"}, {Key: "params", Value: "{\"weights\":[0.5,0.5],\"norm_score\":false}"}}
	out, err = runRanking(t, f, spec)
	require.NoError(t, err)
	require.InDelta(t, .7, out.Results[0].Scores[0], 1e-6)

	// Boost is pushed down. Classic ranking must not apply it again.
	boost := &schemapb.FunctionSchema{Type: schemapb.FunctionType_Rerank, Params: []*commonpb.KeyValuePair{{Key: "reranker", Value: "boost"}}}
	rrf := &schemapb.FunctionSchema{Type: schemapb.FunctionType_Rerank, Params: []*commonpb.KeyValuePair{{Key: "reranker", Value: "rrf"}}}
	spec.FunctionScore = &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{boost}}
	out, err = runRanking(t, searchFrame(a), spec)
	require.NoError(t, err)
	require.Same(t, a, out.Results[0])
	spec.FunctionScore.Functions = append(spec.FunctionScore.Functions, rrf)
	spec.GroupByField, spec.GroupSize, spec.GroupScorer = "val", 2, string(chain.GroupScorerSum)
	for i, d := range f.Results {
		groups := longs(101, int64(i+1), 2)
		groups.FieldName = "val"
		d.GroupByFieldValues = []*schemapb.FieldData{groups}
	}
	out, err = runRanking(t, f, spec)
	require.NoError(t, err)
	require.Equal(t, []int64{2, 3, 1}, out.Results[0].GetIds().GetIntId().GetData())
	require.Equal(t, []int64{2, 2, 1}, out.Results[0].GetGroupByFieldValues()[0].GetScalars().GetLongData().GetData())
}

func TestFunctionChainEmptyAndErrors(t *testing.T) {
	paramtable.Init()
	data := &schemapb.SearchResultData{NumQueries: 2, Topks: []int64{0, 0}, Ids: &schemapb.IDs{}, ElementIndices: &schemapb.LongArray{}, AllSearchCount: 23}
	f := searchFrame(data)
	spec := frame.RerankSpec{NQ: 2, Chain: &chain.ChainRepr{Stage: chaintypes.StageL2Rerank}}
	out, err := runRanking(t, f, spec)
	require.NoError(t, err)
	require.Equal(t, data.Topks, out.Results[0].Topks)
	require.EqualValues(t, 23, out.Results[0].AllSearchCount)
	require.NotNil(t, out.Results[0].ElementIndices)
	spec.Chain.Stage = ""
	_, err = runRanking(t, f, spec)
	require.ErrorContains(t, err, "stage")
	spec.Chain.Stage = chaintypes.StageL2Rerank
	data.Topks = []int64{1, 1}
	_, err = runRanking(t, f, spec)
	require.Error(t, err)
	f.Scores = nil
	_, err = runRanking(t, f, spec)
	require.ErrorContains(t, err, "score info length")
}

func TestRerankReleasesDataFrames(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	d := searchData([]int64{1, 2}, []float32{.9, .8})
	bad := searchData([]int64{1, 2}, []float32{.9})
	empty := searchData(nil, nil)
	fc := chain.NewFuncChainWithAllocator(alloc).SetStage(chaintypes.StageL2Rerank)
	run := func(fc *chain.FuncChain, inputs ...*schemapb.SearchResultData) error {
		_, err := executeRerank(t.Context(), fc, inputs, frame.RerankSpec{NQ: 1}, alloc)
		alloc.AssertSize(t, 0)
		return err
	}
	require.NoError(t, run(fc, d)) // identity result aliases the input
	require.ErrorContains(t, run(fc, d, bad), "scores length")
	require.ErrorContains(t, run(chain.NewFuncChainWithAllocator(alloc), empty), "stage")
	fc.LimitWithOffset(1, 1)
	require.NoError(t, run(fc, d))
	require.NoError(t, run(fc, empty))
	require.Error(t, run(fc, d, d)) // no merge operator
}
