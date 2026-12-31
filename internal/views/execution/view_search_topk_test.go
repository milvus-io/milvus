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

package execution

import (
	"context"
	"math"
	"strconv"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	mock_segcore "github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	chainexpr "github.com/milvus-io/milvus/internal/util/function/chain/expr"
	chaintypes "github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/execution/executiontest"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func runMergedViewSearch(t *testing.T, ctx context.Context, ts *executiontest.Segments, requests ...*querypb.SearchRequest) []*internalpb.SearchResults {
	t.Helper()
	members := make([]SegmentSearchMember, len(requests))
	for i, req := range requests {
		prepared, err := PrepareViewSearch(ctx, ts.Collection, req, ts.Segments, 1)
		require.NoError(t, err)
		defer prepared.Release()
		members[i] = SegmentSearchMember{Context: ctx, Input: prepared}
	}
	parts := make([][]*ViewSearchPart, len(members))
	for _, seg := range ts.Segments {
		for i := range members {
			members[i].Part = &ViewSearchPart{}
			defer members[i].Part.Release()
			parts[i] = append(parts[i], members[i].Part)
		}
		errs, err := ScanMergedViewSegment(ctx, seg, members)
		require.NoError(t, err)
		require.Empty(t, errs)
	}
	results := make([]*internalpb.SearchResults, len(parts))
	for i := range parts {
		results[i] = finishViewSearchStages(t, ctx, parts[i])
	}
	return results
}

func TestViewSearchMergedScanSplitsNQ(t *testing.T) {
	const (
		numSegments       = 2
		msgLength         = 100
		topK        int64 = 5
	)
	subTaskNqs := []int64{1, 2}

	ts := executiontest.NewSegments(t, numSegments, msgLength, executiontest.Options{SkipSearchReq: true})
	defer ts.Cleanup()

	ctx := context.Background()

	requests := make([]*querypb.SearchRequest, len(subTaskNqs))
	for i, nq := range subTaskNqs {
		req, err := mock_segcore.GenQueryRequest(ts.Collection.GetCCollection(), ts.SegmentIDs, nq, topK, executiontest.CollectionID)
		require.NoError(t, err)
		req.Req.IsTopkReduce = i == 0
		req.Req.IsRecallEvaluation = i == 1
		requests[i] = req
	}
	var parse func(*segcore.SearchRequest, []byte) (*segcore.PreparedPlaceholders, error)
	parses := 0
	patch := mockey.Mock((*segcore.SearchRequest).PreparePlaceholders).To(func(req *segcore.SearchRequest, blob []byte) (*segcore.PreparedPlaceholders, error) {
		parses++
		return parse(req, blob)
	}).Origin(&parse).Build()
	defer patch.UnPatch()
	results := runMergedViewSearch(t, ctx, ts, requests...)
	require.Equal(t, 1, parses, "one merged parse across both segments")
	for i, nq := range subTaskNqs {
		res := results[i]
		mock_segcore.CheckSearchResult(t, res, nq, topK)
		require.Equal(t, i == 0, res.GetIsTopkReduce())
		require.Equal(t, i == 1, res.GetIsRecallEvaluation())

		slice := &schemapb.SearchResultData{}
		require.NoError(t, proto.Unmarshal(res.SlicedBlob, slice))
		control := runViewSearchStages(t, ctx, ts.Collection, requests[i], ts.Segments, 1, false)
		want := &schemapb.SearchResultData{}
		require.NoError(t, proto.Unmarshal(control.SlicedBlob, want))
		require.True(t, proto.Equal(want.GetIds(), slice.GetIds()))
		require.InDeltaSlice(t, want.GetScores(), slice.GetScores(), 1e-5)
		assert.Equal(t, int64(numSegments*msgLength), slice.GetAllSearchCount(),
			"sub %d AllSearchCount must match legacy C++ reduce all_search_count", i)
	}
}

func TestViewSearchTakeForOutputDecision(t *testing.T) {
	ts := executiontest.NewSegments(t, 2, 100, executiontest.Options{SkipSearchReq: true})
	defer ts.Cleanup()
	for _, tc := range []struct {
		name                                 string
		nq, topK, planTopK, groupSize, limit int64
		allowed                              bool
	}{
		{"single request", 1, 5, 5, 0, 5, true},
		{"at limit", 2, 5, 5, 0, 10, true},
		{"above limit", 2, 5, 5, 0, 9, false},
		{"limit disabled", 2, 5, 5, 0, 0, true},
		{"optimizer lowered topK", 2, 5, 3, 0, 9, false},
		{"group by above limit", 2, 5, 5, 3, 29, false},
		{"group by at limit", 2, 5, 5, 3, 30, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limit := &paramtable.Get().QueryNodeCfg.TakeForOutputResultCountLimit
			old := limit.SwapTempValue(strconv.FormatInt(tc.limit, 10))
			defer limit.SwapTempValue(old)
			req, err := mock_segcore.GenQueryRequest(ts.Collection.GetCCollection(), ts.SegmentIDs, tc.nq, tc.planTopK, executiontest.CollectionID)
			require.NoError(t, err)
			req.Req.Topk = tc.topK
			var plan planpb.PlanNode
			require.NoError(t, proto.Unmarshal(req.Req.SerializedExprPlan, &plan))
			plan.OutputFieldIds = []int64{103}
			if tc.groupSize > 0 {
				plan.GetVectorAnns().QueryInfo.GroupByFieldId = 103
				plan.GetVectorAnns().QueryInfo.GroupSize = tc.groupSize
			}
			req.Req.SerializedExprPlan, err = proto.Marshal(&plan)
			require.NoError(t, err)
			var decisions []bool
			var setAllowed func(*segcore.SearchPlan, bool)
			patch := mockey.Mock((*segcore.SearchPlan).SetTakeForOutputAllowed).To(func(p *segcore.SearchPlan, allowed bool) {
				decisions = append(decisions, allowed)
				setAllowed(p, allowed)
				limit.SwapTempValue("0")
			}).Origin(&setAllowed).Build()
			defer patch.UnPatch()
			result := runViewSearchStages(t, t.Context(), ts.Collection, req, ts.Segments, 1, false)
			require.Equal(t, []bool{tc.allowed}, decisions)
			require.Equal(t, tc.topK, result.GetTopK())
			data, err := segments.DecodeSearchResults(t.Context(), []*internalpb.SearchResults{result})
			require.NoError(t, err)
			require.NotEmpty(t, data[0].GetScores())
			require.Len(t, data[0].GetFieldsData(), 1)
		})
	}
}

func TestViewSearchMixedTopKWithL1Rerank(t *testing.T) {
	const (
		numSegments     = 2
		msgLength       = 200
		maxTopK         = int64(8)
		floatVecFieldID = 107
	)
	originNqs := []int64{1, 2}
	originTopks := []int64{3, maxTopK}

	// With zero query vectors, these rows have exact L2 distances
	// (row + 0.5)^2, all with a .25 fractional part. The default mock
	// queries produce large distances whose float32 precision can lose
	// fractional parts and make the rounding assertion flaky.
	ts := executiontest.NewSegments(t, numSegments, msgLength, executiontest.Options{
		SkipSearchReq: true,
		MutateInsertData: func(segmentIdx int, data *storage.InsertData) {
			vectors := data.Data[floatVecFieldID].(*storage.FloatVectorFieldData)
			clear(vectors.Data)
			for row := 0; row < msgLength; row++ {
				vectors.Data[row*vectors.Dim] = float32(segmentIdx*msgLength+row) + 0.5
			}
		},
	})
	defer ts.Cleanup()
	ctx := context.Background()

	l1Chain := executiontest.L1FunctionChain(executiontest.MapOpWithParams(
		chaintypes.ScoreFieldName,
		chainexpr.RoundDecimalFuncName,
		map[string]*schemapb.FunctionParamValue{
			"decimal": {Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 0}},
		},
		executiontest.ColumnArg(chaintypes.ScoreFieldName),
	))

	rawRequests := make([]*querypb.SearchRequest, len(originNqs))
	for i := range originNqs {
		req, err := mock_segcore.GenQueryRequest(
			ts.Collection.GetCCollection(), ts.SegmentIDs, originNqs[i], originTopks[i], executiontest.CollectionID)
		require.NoError(t, err)
		placeholder := &commonpb.PlaceholderGroup{}
		require.NoError(t, proto.Unmarshal(req.Req.PlaceholderGroup, placeholder))
		for _, value := range placeholder.GetPlaceholders() {
			for _, vector := range value.GetValues() {
				clear(vector)
			}
		}
		req.Req.PlaceholderGroup, err = proto.Marshal(placeholder)
		require.NoError(t, err)
		rawRequests[i] = req
	}

	buildRequests := func(withL1 bool) []*querypb.SearchRequest {
		t.Helper()
		requests := make([]*querypb.SearchRequest, len(originNqs))
		for i := range originNqs {
			req := proto.Clone(rawRequests[i]).(*querypb.SearchRequest)
			if withL1 {
				plan := &planpb.PlanNode{}
				require.NoError(t, proto.Unmarshal(req.GetReq().GetSerializedExprPlan(), plan))
				plan.QuerynodeFunctionChains = []*schemapb.FunctionChain{l1Chain}
				var err error
				req.Req.SerializedExprPlan, err = proto.Marshal(plan)
				require.NoError(t, err)
			}
			requests[i] = req
		}
		require.NotEqual(t, requests[0].GetReq().GetSerializedExprPlan(), requests[1].GetReq().GetSerializedExprPlan())

		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
		t.Cleanup(func() { paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key) })
		hook := executiontest.FixedTopKQueryHook{TopK: maxTopK, SearchParam: `{}`}
		for i, req := range requests {
			optimized, err := optimizers.OptimizeSearchParams(ctx, req, hook, numSegments, false, func(int64) int64 { return 128 }, "")
			require.NoError(t, err)
			requests[i] = optimized
		}

		require.Equal(t, requests[0].GetReq().GetSerializedExprPlan(), requests[1].GetReq().GetSerializedExprPlan())
		require.Equal(t, originTopks[0], requests[0].GetReq().GetTopk())
		require.Equal(t, originTopks[1], requests[1].GetReq().GetTopk())
		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(requests[0].GetReq().GetSerializedExprPlan(), plan))
		require.Equal(t, maxTopK, plan.GetVectorAnns().GetQueryInfo().GetTopk())
		if withL1 {
			require.Len(t, plan.GetQuerynodeFunctionChains(), 1)
			require.True(t, proto.Equal(l1Chain, plan.GetQuerynodeFunctionChains()[0]))
		} else {
			require.Empty(t, plan.GetQuerynodeFunctionChains())
		}
		return requests
	}

	execute := func(requests []*querypb.SearchRequest) []*schemapb.SearchResultData {
		t.Helper()
		results := make([]*schemapb.SearchResultData, len(requests))
		for i, res := range runMergedViewSearch(t, ctx, ts, requests...) {
			require.NotNil(t, res)
			require.Equal(t, originNqs[i], res.GetNumQueries())
			require.Equal(t, originTopks[i], res.GetTopK())
			data := &schemapb.SearchResultData{}
			require.NoError(t, proto.Unmarshal(res.GetSlicedBlob(), data))
			require.Equal(t, originNqs[i], data.GetNumQueries())
			require.Equal(t, originTopks[i], data.GetTopK())
			require.Len(t, data.GetTopks(), int(originNqs[i]))
			var rowCount int64
			for _, topK := range data.GetTopks() {
				require.LessOrEqual(t, topK, originTopks[i])
				rowCount += topK
			}
			require.Len(t, data.GetScores(), int(rowCount))
			require.Equal(t, int(rowCount), typeutil.GetSizeOfIDs(data.GetIds()))
			require.Equal(t, int64(numSegments*msgLength), data.GetAllSearchCount())
			results[i] = data
		}
		return results
	}

	baseline := execute(buildRequests(false))
	reranked := execute(buildRequests(true))
	for i := range baseline {
		require.Equal(t, baseline[i].GetTopks(), reranked[i].GetTopks())
		require.Len(t, reranked[i].GetScores(), len(baseline[i].GetScores()))
		require.Len(t, baseline[i].GetScores(), int(originNqs[i]*originTopks[i]))
		for j, score := range baseline[i].GetScores() {
			require.Equal(t, 0.25, math.Abs(float64(score)-math.Trunc(float64(score))),
				"baseline scores must be fractional to prove L1 rounding executed")
			assert.Equal(t, float32(math.Round(float64(score))), reranked[i].GetScores()[j])
		}
	}
}

func TestViewSearchL1UsesRequestedTopKAfterPlanOptimization(t *testing.T) {
	const (
		maxTopK      int64 = 8
		nqSmall      int64 = 1
		nqLarge      int64 = 2
		msgLength          = 200
		int32FieldID int64 = 103
		pkFieldID    int64 = 109
	)

	// Keep the inserted vectors generated by the mock so the ANN search returns
	// a stable candidate ranking; the scalar field below makes the L1 stage
	// sensitive to whether the reduce window is 3 or 8.
	ts := executiontest.NewSegments(t, 2, msgLength, executiontest.Options{
		SkipSearchReq: true,
		MutateInsertData: func(segmentIdx int, data *storage.InsertData) {
			pks := data.Data[pkFieldID].(*storage.Int64FieldData)
			values := data.Data[int32FieldID].(*storage.Int32FieldData)
			for row := range pks.Data {
				pks.Data[row] = int64(segmentIdx*msgLength + row)
				values.Data[row] = int32(segmentIdx*msgLength + row)
			}
		},
	})
	defer ts.Cleanup()

	ctx := context.Background()
	l1Chain := executiontest.L1FunctionChain(executiontest.MapOpWithParams(
		chaintypes.ScoreFieldName,
		chainexpr.NumCombineFuncName,
		map[string]*schemapb.FunctionParamValue{
			chaintypes.NumCombineParamMode: executiontest.StringParam(chaintypes.NumCombineModeSum),
		},
		executiontest.ColumnArg(chaintypes.ScoreFieldName),
		executiontest.ColumnArg("int32Field"),
	))

	setPlanTopK := func(req *querypb.SearchRequest, topK int64) {
		t.Helper()
		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(req.GetReq().GetSerializedExprPlan(), plan))
		plan.GetVectorAnns().GetQueryInfo().Topk = topK
		plan.QuerynodeFunctionChains = []*schemapb.FunctionChain{l1Chain}
		serialized, err := proto.Marshal(plan)
		require.NoError(t, err)
		req.Req.SerializedExprPlan = serialized
	}

	makeRequest := func(nq, requestTopK int64) *querypb.SearchRequest {
		req, err := mock_segcore.GenQueryRequest(
			ts.Collection.GetCCollection(), ts.SegmentIDs, nq, requestTopK, executiontest.CollectionID)
		require.NoError(t, err)
		setPlanTopK(req, maxTopK)
		return req
	}

	baseRequests := []*querypb.SearchRequest{
		makeRequest(nqSmall, 3),
		makeRequest(nqLarge, maxTopK),
	}
	// Both requests share an optimized ANN plan and retain their requested TopK.
	baseRequests[1].Req.SerializedExprPlan = append([]byte(nil), baseRequests[0].Req.SerializedExprPlan...)

	decode := func(result *internalpb.SearchResults) *schemapb.SearchResultData {
		t.Helper()
		data := &schemapb.SearchResultData{}
		require.NoError(t, proto.Unmarshal(result.GetSlicedBlob(), data))
		return data
	}

	cloneRequest := func(req *querypb.SearchRequest, requestTopK, planTopK int64) *querypb.SearchRequest {
		cloned := proto.Clone(req).(*querypb.SearchRequest)
		cloned.Req.Topk = requestTopK
		setPlanTopK(cloned, planTopK)
		return cloned
	}

	merged := runMergedViewSearch(t, ctx, ts,
		cloneRequest(baseRequests[0], 3, maxTopK),
		cloneRequest(baseRequests[1], maxTopK, maxTopK),
	)
	independentSmall := decode(runViewSearchStages(t, ctx, ts.Collection, cloneRequest(baseRequests[0], 3, 3), ts.Segments, 1, false))
	independentLarge := decode(runViewSearchStages(t, ctx, ts.Collection, cloneRequest(baseRequests[1], maxTopK, maxTopK), ts.Segments, 1, false))

	ids := func(data *schemapb.SearchResultData) []int64 {
		t.Helper()
		intIDs, ok := data.GetIds().GetIdField().(*schemapb.IDs_IntId)
		require.True(t, ok)
		return intIDs.IntId.GetData()
	}
	assertEquivalent := func(name string, got, want *schemapb.SearchResultData) {
		t.Helper()
		require.Equal(t, want.GetTopks(), got.GetTopks(), "%s topks", name)
		require.Equal(t, ids(want), ids(got), "%s ids and ordering", name)
		require.Len(t, got.GetScores(), len(want.GetScores()), "%s score count", name)
		for i := range want.GetScores() {
			assert.InDelta(t, want.GetScores()[i], got.GetScores()[i], 1e-5, "%s score[%d]", name, i)
		}
		require.Equal(t, want.GetAllSearchCount(), got.GetAllSearchCount(), "%s all search count", name)
	}

	// The independent TopK=3 result is the reference candidate-window
	// behavior: a merged task must not rerank it using the merged TopK=8 window.
	assertEquivalent("small merged request", decode(merged[0]), independentSmall)
	assertEquivalent("large merged request", decode(merged[1]), independentLarge)
}

func TestViewSearchMixedGroupByTopKWithL1Rerank(t *testing.T) {
	const (
		maxTopK        int64 = 8
		groupByFieldID int64 = 103 // Int32, provides more than two groups
		groupSize      int64 = 2
	)
	originNqs := []int64{1, 2}
	originTopks := []int64{3, maxTopK}

	ts := executiontest.NewSegments(t, 2, 200, executiontest.Options{SkipSearchReq: true})
	defer ts.Cleanup()
	ctx := context.Background()

	l1Chain := executiontest.L1FunctionChain(executiontest.MapOpWithParams(
		chaintypes.ScoreFieldName,
		chainexpr.RoundDecimalFuncName,
		map[string]*schemapb.FunctionParamValue{
			"decimal": {Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 0}},
		},
		executiontest.ColumnArg(chaintypes.ScoreFieldName),
	))

	buildRequest := func(nq, requestTopK int64) *querypb.SearchRequest {
		req, err := mock_segcore.GenQueryRequest(
			ts.Collection.GetCCollection(), ts.SegmentIDs, nq, requestTopK, executiontest.CollectionID)
		require.NoError(t, err)
		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(req.GetReq().GetSerializedExprPlan(), plan))
		plan.GetVectorAnns().QueryInfo.GroupByFieldId = groupByFieldID
		plan.GetVectorAnns().QueryInfo.GroupSize = groupSize
		plan.QuerynodeFunctionChains = []*schemapb.FunctionChain{l1Chain}
		req.Req.SerializedExprPlan, err = proto.Marshal(plan)
		require.NoError(t, err)
		return req
	}

	// Scan three query vectors together, then reduce each request with its own TopK.
	receiverReq := buildRequest(originNqs[0], originTopks[0])
	otherReq := buildRequest(originNqs[1], originTopks[1])
	// Use identical plan bytes while retaining request-level TopKs to exercise
	// independent L1 reductions with the same optimized plan.
	var receiverPlan planpb.PlanNode
	require.NoError(t, proto.Unmarshal(receiverReq.GetReq().GetSerializedExprPlan(), &receiverPlan))
	receiverPlan.GetVectorAnns().QueryInfo.Topk = maxTopK
	serializedPlan, err := proto.Marshal(&receiverPlan)
	require.NoError(t, err)
	receiverReq.Req.SerializedExprPlan = serializedPlan
	otherReq.Req.SerializedExprPlan = append([]byte(nil), serializedPlan...)
	for i, result := range runMergedViewSearch(t, ctx, ts, receiverReq, otherReq) {
		expectedNQ := originNqs[i]
		require.NotNil(t, result)
		require.Equal(t, expectedNQ, result.GetNumQueries())
		require.Equal(t, originTopks[i], result.GetTopK())

		data := &schemapb.SearchResultData{}
		require.NoError(t, proto.Unmarshal(result.GetSlicedBlob(), data))
		require.Equal(t, expectedNQ, data.GetNumQueries())
		require.Equal(t, originTopks[i], data.GetTopK())
		require.Len(t, data.GetTopks(), int(expectedNQ))
		require.Len(t, data.GetGroupByFieldValues(), 1)
		require.Equal(t, groupByFieldID, data.GetGroupByFieldValues()[0].GetFieldId())

		var rowCount int
		for _, topK := range data.GetTopks() {
			require.LessOrEqual(t, topK, originTopks[i]*groupSize)
			rowCount += int(topK)
		}
		require.Len(t, data.GetScores(), rowCount)
		require.Equal(t, rowCount, typeutil.GetSizeOfIDs(data.GetIds()))

		groups := data.GetGroupByFieldValues()[0].GetScalars().GetIntData().GetData()
		require.Len(t, groups, rowCount)
		counts := make(map[int32]int)
		for _, group := range groups {
			counts[group]++
			require.LessOrEqual(t, counts[group], int(groupSize))
		}
		require.GreaterOrEqual(t, len(counts), 2,
			"group-by reduce should retain multiple groups for sub-task %d", i)
		for _, score := range data.GetScores() {
			assert.Equal(t, float32(math.Trunc(float64(score))), score,
				"L1 normalization should round scores for sub-task %d", i)
		}
	}
}
