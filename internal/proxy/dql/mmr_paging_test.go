// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dql

import (
	"context"
	"math"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func hybridMMRPageRequest(t *testing.T, offset int64, useChain bool) *milvuspb.HybridSearchRequest {
	t.Helper()
	placeholder, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{
		Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{make([]byte, 8)},
	}}})
	require.NoError(t, err)
	req := &milvuspb.HybridSearchRequest{
		CollectionName: mmrTestSchema().GetName(),
		RankParams: []*commonpb.KeyValuePair{
			{Key: LimitKey, Value: "2"}, {Key: OffsetKey, Value: strconv.FormatInt(offset, 10)},
		},
	}
	for range 2 {
		req.Requests = append(req.Requests, &milvuspb.SearchRequest{
			Nq:          1,
			SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: placeholder},
			SearchParams: []*commonpb.KeyValuePair{
				{Key: AnnsFieldKey, Value: "vec"}, {Key: common.MetricTypeKey, Value: metric.COSINE},
			},
		})
	}
	if useChain {
		req.FunctionChains = []*schemapb.FunctionChain{l2FunctionChain(
			&schemapb.FunctionChainOp{Op: "merge", Params: map[string]*schemapb.FunctionParamValue{"strategy": chainStringParam("rrf")}},
			&schemapb.FunctionChainOp{Op: "mmr", Inputs: []string{"vec"}, Params: map[string]*schemapb.FunctionParamValue{
				"candidate_size": chainIntParam(4), "lambda": chainDoubleParam(0.2), "similarity": chainStringParam(metric.COSINE),
			}},
		)}
	} else {
		score := mmrFunctionScore(&commonpb.KeyValuePair{Key: "candidate_size", Value: "4"}, &commonpb.KeyValuePair{Key: "lambda", Value: "0.2"})
		score.Functions[0].InputFieldNames = []string{"vec"}
		rrf := &schemapb.FunctionSchema{Type: schemapb.FunctionType_Rerank, Params: []*commonpb.KeyValuePair{{Key: "reranker", Value: "rrf"}}}
		score.Functions = append([]*schemapb.FunctionSchema{rrf}, score.Functions...)
		req.FunctionScore = score
	}
	return req
}

func planHybridMMRPage(req *milvuspb.HybridSearchRequest) (*SearchTask, error) {
	return planHybridMMR(req, mmrTestSchema(), 1)
}

func planHybridMMR(req *milvuspb.HybridSearchRequest, schema *schemapb.CollectionSchema, nq int64) (*SearchTask, error) {
	ctx := context.Background()
	task, _ := NewHybridSearchTask(ctx, &namespaceRequeryMockNode{}, nil, req, true, timerecord.NewTimeRecorder("mmr"))
	task.schema = mustNewSchemaInfo(schema)
	task.collectionName = req.GetCollectionName()
	task.IsAdvanced = true
	task.Nq = nq
	return task, task.initAdvancedSearchRequest(ctx)
}

func TestMMRBoostedSingleRoute(t *testing.T) {
	paramtable.Init()
	// A boost of 3 puts all cosine scores above 1. Clipping them as raw
	// similarities makes the last (most diverse) row incorrectly win second.
	for _, tc := range []struct {
		name, metric string
		subBoost     bool
		scores       []float32
	}{
		{"top-level boost", metric.COSINE, false, []float32{3, 2.25, 1.5}},
		{"sub-search boost", metric.COSINE, true, []float32{3, 2.25, 1.5}},
		{"preserve distance direction", metric.L2, true, []float32{0, 1.5, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := hybridMMRPageRequest(t, 0, false)
			req.Requests = req.Requests[:1]
			req.Requests[0].SearchParams[1].Value = tc.metric
			mmr := rerankFunction("mmr", map[string]string{
				"lambda": "0.9", "candidate_size": "3", "similarity": `["COSINE","IP"]`,
			})
			mmr.InputFieldNames = []string{"vec", "sparse"}
			boost := rerankFunction("boost", map[string]string{"weight": "3"})
			req.FunctionScore.Functions = []*schemapb.FunctionSchema{boost, mmr}
			if tc.subBoost {
				req.Requests[0].FunctionScore = &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{boost}}
				req.FunctionScore.Functions = []*schemapb.FunctionSchema{mmr}
			}
			task, err := planHybridMMR(req, mmrMultiFieldSchema(), 1)
			require.NoError(t, err)
			op, err := newRerankOperator(task, nil)
			require.NoError(t, err)
			vec := mmrRequeryFields(3)[1]
			vec.GetVectors().GetFloatVector().Data = []float32{1, 0, .75, .661438, .5, .866025}
			row := typeutil.CreateSparseFloatRow([]uint32{1}, []float32{1})
			results := []*milvuspb.SearchResults{{Results: &schemapb.SearchResultData{
				NumQueries: 1, TopK: 3, Topks: []int64{3}, Ids: testSearchResultIDs(1, 2, 3),
				Scores: tc.scores, FieldsData: []*schemapb.FieldData{vec, mmrSparseField(row, row, row)},
			}}}
			ctx, span := noop.NewTracerProvider().Tracer("test").Start(context.Background(), "mmr")
			defer span.End()
			out, err := op.run(ctx, span, results, testSearchScoreInfos(tc.metric))
			require.NoError(t, err)
			got := out[0].(*milvuspb.SearchResults).GetResults()
			require.Equal(t, []int64{1, 2}, got.GetIds().GetIntId().GetData())
			require.Equal(t, tc.scores[:2], got.Scores)
		})
	}
}

func TestHybridMMRFixedWindow(t *testing.T) {
	paramtable.Init()
	quota := &paramtable.Get().QuotaConfig.MaxQueryResultWindow
	previous := quota.SwapTempValue("4")
	t.Cleanup(func() { quota.SwapTempValue(previous) })

	// An implicit limit of 2 on page one would hide candidate 3, the most
	// diverse second pick. Growing that limit on page two would repeat ID 2.
	vectors := []float32{1, 0, 1, 0, -1, 0, 0, 1}
	for _, tc := range []struct {
		name          string
		useChain      bool
		explicitLimit bool
	}{
		{"function score", false, false},
		{"chain with request limit", true, false},
		{"chain with explicit limit", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page := func(offset int64) []int64 {
				req := hybridMMRPageRequest(t, offset, tc.useChain)
				if tc.explicitLimit {
					// An SDK default page larger than W must not override the
					// explicit chain limit or offset.
					req.RankParams[0].Value, req.RankParams[1].Value = "10", "1"
					limit := l2LimitFunctionChain(2).Ops[0]
					limit.Params["offset"] = chainIntParam(offset)
					req.FunctionChains[0].Ops = append(req.FunctionChains[0].Ops, limit)
				}
				task, err := planHybridMMRPage(req)
				require.NoError(t, err)
				require.False(t, task.GetIsTopkReduce())
				var results []*milvuspb.SearchResults
				for _, sub := range task.GetSubReqs() {
					require.Equal(t, int64(4), sub.GetTopk())
					require.Equal(t, internalpb.SearchType_DEFAULT, sub.GetSearchType())
					plan := &planpb.PlanNode{}
					require.NoError(t, proto.Unmarshal(sub.GetSerializedExprPlan(), plan))
					require.Equal(t, sub.GetTopk(), plan.GetVectorAnns().GetQueryInfo().GetTopk())
					fields := mmrRequeryFields(4)
					fields[1].GetVectors().GetFloatVector().Data = vectors
					hits := &schemapb.SearchResultData{}
					require.NoError(t, proto.Unmarshal(mmrSearchResultWithFields(4, fields).GetSlicedBlob(), hits))
					results = append(results, &milvuspb.SearchResults{Results: hits})
				}
				op, err := newRerankOperator(task, nil)
				require.NoError(t, err)
				ctx, span := noop.NewTracerProvider().Tracer("test").Start(context.Background(), "mmr")
				defer span.End()
				out, err := op.run(ctx, span, results, testSearchScoreInfos(metric.COSINE, metric.COSINE))
				require.NoError(t, err)
				return out[0].(*milvuspb.SearchResults).GetResults().GetIds().GetIntId().GetData()
			}
			require.Equal(t, []int64{1, 3}, page(0))
			require.Equal(t, []int64{4, 2}, page(2))
			require.Equal(t, []int64{2}, page(3))
			require.Empty(t, page(4))
			require.Empty(t, page(math.MaxInt64))
		})
	}
}

func TestHybridMMRRetainsPlannedWindowAfterRefresh(t *testing.T) {
	paramtable.Init()
	quota := &paramtable.Get().ProxyCfg.MaxResultEntries
	previous := quota.SwapTempValue("4")
	t.Cleanup(func() { quota.SwapTempValue(previous) })

	for _, tc := range []struct {
		name, newMax string
		useChain     bool
		offset       int64
	}{
		{"function score increase", "100", false, 4},
		{"function score decrease", "2", false, 2},
		{"function chain increase", "100", true, 4},
		{"function chain decrease", "2", true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			maxSize := &paramtable.Get().FunctionCfg.MMRMaxCandidateSize
			old := maxSize.SwapTempValue("4")
			t.Cleanup(func() { maxSize.SwapTempValue(old) })
			req := hybridMMRPageRequest(t, tc.offset, tc.useChain)
			if tc.useChain {
				delete(req.FunctionChains[0].Ops[1].Params, "candidate_size")
			} else {
				mmr := req.FunctionScore.Functions[1]
				mmr.Params = slices.DeleteFunc(mmr.Params, func(kv *commonpb.KeyValuePair) bool { return kv.Key == "candidate_size" })
			}
			task, err := planHybridMMRPage(req)
			require.NoError(t, err)
			require.NoError(t, ValidateTask(task))
			require.EqualValues(t, 4, task.rankParams.mmrWindow)

			// Disjoint ANN routes yield eight hits. RRF interleaves their IDs,
			// and identical vectors keep the first four in that order.
			reader := &mmrHitReader{fields: mmrRequeryFields(8)}
			copy(reader.fields[1].GetVectors().GetFloatVector().Data, []float32{1, 0, 1, 0, 1, 0, 1, 0})
			var subs []*internalpb.SubSearchResults
			for i := range int64(2) {
				subs = append(subs, &internalpb.SubSearchResults{
					ReqIndex: i, MetricType: metric.COSINE, NumQueries: 1, TopK: 4,
					HitLocations: mmrLocations(i, i+2, i+4, i+6),
					ResultData: &schemapb.SearchResultData{
						NumQueries: 1, TopK: 4, Topks: []int64{4},
						Ids: testSearchResultIDs(i+1, i+3, i+5, i+7), Scores: []float32{1, .9, .8, .7},
					},
				})
			}
			legacy := &fakeLegacyQueryClient{searchResult: &queryclient.LegacySearchResult{
				Hits:    queryclient.NewSearchHitMaterialization(reader),
				Results: []*internalpb.SearchResults{{IsAdvanced: true, SubResults: subs}},
			}}
			task.viewQueryClient = &fakeLegacyViewQueryClient{legacy: legacy}
			require.NoError(t, task.executeByQueryView(t.Context()))
			maxSize.SwapTempValue(tc.newMax)
			require.NoError(t, task.PostExecute(t.Context()))
			ids := task.result.Results.Ids.GetIntId().GetData()
			if tc.offset == 4 {
				assert.Empty(t, reader.offsets)
				assert.Empty(t, ids)
			} else {
				assert.Equal(t, [][]int64{{0, 1, 2, 3}}, reader.offsets)
				assert.Equal(t, []int64{3, 4}, ids)
			}
		})
	}
}

func TestHybridMMRSubSearchLimits(t *testing.T) {
	paramtable.Init()
	req := hybridMMRPageRequest(t, 1, false)
	topK := &commonpb.KeyValuePair{Key: TopKKey, Value: "3"}
	req.Requests[0].SearchParams = append(req.Requests[0].SearchParams, topK)
	task, err := planHybridMMRPage(req)
	require.NoError(t, err)
	require.Equal(t, int64(3), task.SubReqs[0].GetTopk())
	require.Equal(t, int64(4), task.SubReqs[1].GetTopk())

	topK.Value = "bad"
	_, err = planHybridMMRPage(req)
	require.ErrorContains(t, err, TopKKey)

	req = hybridMMRPageRequest(t, -1, false)
	_, err = planHybridMMRPage(req)
	require.ErrorContains(t, err, OffsetKey)

	req = hybridMMRPageRequest(t, 0, true)
	req.RankParams = append(req.RankParams, &commonpb.KeyValuePair{Key: GroupByFieldsKey, Value: "pk,tag"})
	_, err = planHybridMMRPage(req)
	require.ErrorContains(t, err, "mmr: cannot be combined with group_by")

	req = hybridMMRPageRequest(t, 0, false)
	req.Requests[0].SearchParams = append(req.Requests[0].SearchParams, &commonpb.KeyValuePair{Key: IteratorField, Value: "true"})
	_, err = planHybridMMRPage(req)
	require.ErrorContains(t, err, "mmr is not supported with search iterator")

	t.Run("ANN quota checks the actual route limit", func(t *testing.T) {
		quota := &paramtable.Get().QuotaConfig.TopKLimit
		previous := quota.SwapTempValue("3")
		t.Cleanup(func() { quota.SwapTempValue(previous) })
		req := hybridMMRPageRequest(t, 0, true)
		_, err := planHybridMMRPage(req)
		require.ErrorContains(t, err, "topk [4] is invalid")
		for _, sub := range req.Requests {
			sub.SearchParams = append(sub.SearchParams, &commonpb.KeyValuePair{Key: TopKKey, Value: "3"})
		}
		_, err = planHybridMMRPage(req)
		require.NoError(t, err)
	})

	t.Run("fused window quota", func(t *testing.T) {
		quota := &paramtable.Get().QuotaConfig.MaxQueryResultWindow
		previous := quota.SwapTempValue("3")
		t.Cleanup(func() { quota.SwapTempValue(previous) })
		_, err := planHybridMMRPage(hybridMMRPageRequest(t, 0, true))
		require.ErrorContains(t, err, "max query result window")
	})

	// Existing non-MMR routes still retrieve the requested page depth.
	req = hybridMMRPageRequest(t, 1, false)
	req.FunctionScore.Functions = req.FunctionScore.Functions[:1]
	task, err = planHybridMMRPage(req)
	require.NoError(t, err)
	require.Equal(t, int64(3), task.SubReqs[0].GetTopk())
	require.True(t, task.GetIsTopkReduce())
}

func TestHybridMMRRejectsMismatchedFieldOptionsDuringPlanning(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		key   string
		value string
		param *schemapb.FunctionParamValue
	}{
		{"weights", "[1]", chainArrayParam(chainIntParam(1))},
		{"similarity", `["IP"]`, chainArrayParam(chainStringParam(metric.IP))},
	} {
		for _, useChain := range []bool{false, true} {
			req := hybridMMRPageRequest(t, 0, useChain)
			fields := []string{"vec", "sparse"}
			if useChain {
				mmr := req.FunctionChains[0].Ops[1]
				mmr.Inputs, mmr.Params[tc.key] = fields, tc.param
			} else {
				mmr := req.FunctionScore.Functions[1]
				mmr.InputFieldNames = fields
				mmr.Params = append(mmr.Params, &commonpb.KeyValuePair{Key: tc.key, Value: tc.value})
			}
			_, err := planHybridMMR(req, mmrMultiFieldSchema(), 1)
			require.ErrorContains(t, err, tc.key)
			require.ErrorContains(t, err, "one value per vector field")
		}
	}
}

func TestHybridMMRFusedEntryQuota(t *testing.T) {
	paramtable.Init()
	quota := &paramtable.Get().ProxyCfg.MaxResultEntries
	previous := quota.SwapTempValue("2")
	t.Cleanup(func() { quota.SwapTempValue(previous) })
	for _, useChain := range []bool{true, false} {
		req := hybridMMRPageRequest(t, 2, useChain)
		for _, sub := range req.Requests {
			sub.SearchParams = append(sub.SearchParams, &commonpb.KeyValuePair{Key: TopKKey, Value: "2"})
		}
		task, err := planHybridMMRPage(req)
		require.NoError(t, err)
		require.ErrorContains(t, ValidateTask(task), "number of result entries")
		for _, sub := range req.Requests {
			sub.SearchParams[len(sub.SearchParams)-1].Value = "1"
		}
		task, err = planHybridMMRPage(req)
		require.NoError(t, err)
		require.NoError(t, ValidateTask(task))
	}
}

func TestMMRDeepOffsetUsesCandidateWindowForQuota(t *testing.T) {
	paramtable.Init()
	cfg := paramtable.Get()
	key := cfg.QuotaConfig.TopKLimit.Key
	require.NoError(t, cfg.Save(key, "100"))
	t.Cleanup(func() { cfg.Reset(key) })

	for _, offset := range []int64{95, 100, math.MaxInt64} {
		t.Run(strconv.FormatInt(offset, 10), func(t *testing.T) {
			ctx := context.Background()
			schema := mmrTestSchema()
			params := []*commonpb.KeyValuePair{
				{Key: AnnsFieldKey, Value: "vec"},
				{Key: TopKKey, Value: "10"},
				{Key: OffsetKey, Value: strconv.FormatInt(offset, 10)},
			}
			task := &SearchTask{
				ctx:            ctx,
				collectionName: schema.GetName(),
				SearchRequest: &internalpb.SearchRequest{
					Base:         &commonpb.MsgBase{MsgType: commonpb.MsgType_Search},
					CollectionID: 1,
					PartitionIDs: []int64{1},
					DslType:      commonpb.DslType_BoolExprV1,
				},
				request: &milvuspb.SearchRequest{
					CollectionName: schema.GetName(),
					SearchParams:   params,
					FunctionScore:  mmrFunctionScore(),
				},
				schema:     mustNewSchemaInfo(schema),
				tr:         timerecord.NewTimeRecorder("test"),
				queryInfos: []*planpb.QueryInfo{{}},
			}
			require.NoError(t, task.initSearchRequest(ctx))
			require.NotNil(t, task.mmrPage)
			assert.Equal(t, mmrPage{window: 100, limit: 10, offset: offset}, *task.mmrPage)
			assert.Equal(t, int64(100), task.GetTopk())
			assert.Zero(t, task.GetOffset())

			page := chain.NewSearchParams(1, 10, offset, -1)
			page.AnnsFields = []string{"vec"}
			_, err := buildChainFromMeta(task.rerankMeta, schema, []string{"COSINE"}, page, nil)
			require.NoError(t, err)

			_, err = parseSearchInfo(params, schema, nil, false)
			require.Error(t, err)
		})
	}
}
