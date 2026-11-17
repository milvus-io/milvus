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

package optimizers

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type fakePolicyQueryHook struct {
	allowAutoInFilter bool
	sampleRows        int32
	initErr           error
	observedInput     *extension.FilterStrategyInput
	lastRunParams     map[string]any
}

func (f *fakePolicyQueryHook) Run(params map[string]any) error {
	f.lastRunParams = params
	params[common.SearchParamKey] = `{"ef":120}`
	return nil
}
func (f *fakePolicyQueryHook) Init(string) error                        { return f.initErr }
func (f *fakePolicyQueryHook) InitTuningConfig(map[string]string) error { return nil }
func (f *fakePolicyQueryHook) DeleteTuningConfig(string) error          { return nil }
func (f *fakePolicyQueryHook) CalculateEffectiveSegmentNum(rowCounts []int64, _ int64) int {
	return len(rowCounts)
}

func (f *fakePolicyQueryHook) ShouldUseInFilter(input extension.FilterStrategyInput) (bool, int32) {
	copied := input
	f.observedInput = &copied
	rows := f.sampleRows
	if rows <= 0 {
		rows = 24
	}
	return f.allowAutoInFilter, rows
}

func (f *fakePolicyQueryHook) DecideSegmentInFilter(in extension.SegmentInFilterInput) bool {
	return in.SampledFilterRatio <= 0.90
}

func makeSearchReqWithPlan(t *testing.T, anns *planpb.VectorANNS) *querypb.SearchRequest {
	t.Helper()
	raw, err := proto.Marshal(&planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{VectorAnns: anns}})
	require.NoError(t, err)
	return &querypb.SearchRequest{
		Req: &internalpb.SearchRequest{
			CollectionID:       1001,
			Topk:               100,
			SearchType:         internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER,
			SerializedExprPlan: raw,
		},
		TotalChannelNum: 1,
	}
}

func TestResolveSearchFilterStrategyAndTwoStageInteraction(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	// Verify autoFilterStrategy.enable defaults strictly to false.
	assert.False(t, pt.AutoIndexConfig.AutoFilterStrategyEnable.GetAsBool())

	oldEnable := pt.AutoIndexConfig.Enable.GetValue()
	oldAutoFilter := pt.AutoIndexConfig.AutoFilterStrategyEnable.GetValue()
	oldTwoStage := pt.AutoIndexConfig.TwoStageSearchEnabled.GetValue()
	oldMinSegs := pt.AutoIndexConfig.TwoStageSearchMinNumSegments.GetValue()
	oldMinTopk := pt.AutoIndexConfig.TwoStageSearchMinTopk.GetValue()
	t.Cleanup(func() {
		_ = pt.Save(pt.AutoIndexConfig.Enable.Key, oldEnable)
		_ = pt.Save(pt.AutoIndexConfig.AutoFilterStrategyEnable.Key, oldAutoFilter)
		_ = pt.Save(pt.AutoIndexConfig.TwoStageSearchEnabled.Key, oldTwoStage)
		_ = pt.Save(pt.AutoIndexConfig.TwoStageSearchMinNumSegments.Key, oldMinSegs)
		_ = pt.Save(pt.AutoIndexConfig.TwoStageSearchMinTopk.Key, oldMinTopk)
	})
	require.NoError(t, pt.Save(pt.AutoIndexConfig.Enable.Key, "true"))
	require.NoError(t, pt.Save(pt.AutoIndexConfig.TwoStageSearchEnabled.Key, "true"))
	require.NoError(t, pt.Save(pt.AutoIndexConfig.TwoStageSearchMinNumSegments.Key, "2"))
	require.NoError(t, pt.Save(pt.AutoIndexConfig.TwoStageSearchMinTopk.Key, "10"))

	pred := &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{
			UnaryRangeExpr: &planpb.UnaryRangeExpr{
				ColumnInfo: &planpb.ColumnInfo{FieldId: 102, DataType: schemapb.DataType_VarChar},
				Op:         planpb.OpType_InnerMatch,
			},
		},
	}

	t.Run("default autoFilterStrategy.enable=false stays on Pre unless explicit in_filter hint is set", func(t *testing.T) {
		require.NoError(t, pt.Save(pt.AutoIndexConfig.AutoFilterStrategyEnable.Key, "false"))
		hook := &fakePolicyQueryHook{allowAutoInFilter: true}
		req := makeSearchReqWithPlan(t, &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector,
			FieldId:    101,
			Predicates: pred,
			QueryInfo:  &planpb.QueryInfo{Topk: 100, GroupByFieldId: -1, SearchParams: `{"level":1,"__auto_in_filter":true}`},
		})
		skipTwoStage, err := ResolveSearchFilterStrategy(context.Background(), req, hook, "HNSW", nil)
		require.NoError(t, err)
		assert.False(t, skipTwoStage)
		assert.Nil(t, hook.observedInput)
		assert.True(t, ShouldUseTwoStageSearch(req, 8))
		var outPlan planpb.PlanNode
		require.NoError(t, proto.Unmarshal(req.GetReq().GetSerializedExprPlan(), &outPlan))
		assert.NotContains(t, outPlan.GetVectorAnns().GetQueryInfo().GetSearchParams(), common.AutoInFilterKey)
	})

	t.Run("explicit in_filter hint bypasses TwoStage and survives OptimizeSearchParams with global refine when autoFilter=false", func(t *testing.T) {
		require.NoError(t, pt.Save(pt.AutoIndexConfig.AutoFilterStrategyEnable.Key, "false"))
		oldRefine := pt.AutoIndexConfig.GlobalRefineEnable.GetValue()
		t.Cleanup(func() { _ = pt.Save(pt.AutoIndexConfig.GlobalRefineEnable.Key, oldRefine) })
		require.NoError(t, pt.Save(pt.AutoIndexConfig.GlobalRefineEnable.Key, "true"))

		hook := &fakePolicyQueryHook{allowAutoInFilter: false}
		req := makeSearchReqWithPlan(t, &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector,
			FieldId:    101,
			Predicates: pred,
			QueryInfo:  &planpb.QueryInfo{Topk: 100, GroupByFieldId: -1, SearchParams: `{"level":1,"hints":"in_filter","__auto_in_filter":true}`},
		})
		skipTwoStage, err := ResolveSearchFilterStrategy(context.Background(), req, hook, "HNSW", nil)
		require.NoError(t, err)
		assert.True(t, skipTwoStage)
		assert.Nil(t, hook.observedInput)

		optimized, err := OptimizeSearchParams(context.Background(), req, hook, 4, false, func(int64) int64 { return 768 }, "HNSW")
		require.NoError(t, err)
		assert.Contains(t, hook.lastRunParams, common.SearchTopkRatioKey)
		assert.Contains(t, hook.lastRunParams, common.RefineTopkRatioKey)

		var outPlan planpb.PlanNode
		require.NoError(t, proto.Unmarshal(optimized.GetReq().GetSerializedExprPlan(), &outPlan))
		assert.Equal(t, "in_filter", outPlan.GetVectorAnns().GetQueryInfo().GetHints())
		assert.NotContains(t, outPlan.GetVectorAnns().GetQueryInfo().GetSearchParams(), common.AutoInFilterKey)
	})

	t.Run("autoFilterStrategy.enable=true owns decision via whitelist and overrides explicit hints", func(t *testing.T) {
		require.NoError(t, pt.Save(pt.AutoIndexConfig.AutoFilterStrategyEnable.Key, "true"))
		scalarFn := func(fid int64) []string {
			if fid == 102 {
				return []string{"STL_SORT"}
			}
			return nil
		}

		// 1. Whitelist hit overrides explicit "disable" hint -> runs auto in_filter
		hitHook := &fakePolicyQueryHook{allowAutoInFilter: true}
		hitReq := makeSearchReqWithPlan(t, &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector,
			FieldId:    101,
			Predicates: pred,
			QueryInfo:  &planpb.QueryInfo{Topk: 100, GroupByFieldId: -1, Hints: "disable", SearchParams: `{"level":1,"hints":"disable"}`},
		})
		skipTwoStage, err := ResolveSearchFilterStrategy(context.Background(), hitReq, hitHook, "HNSW", scalarFn)
		require.NoError(t, err)
		assert.True(t, skipTwoStage)
		require.NotNil(t, hitHook.observedInput)
		assert.True(t, hitHook.observedInput.AutoFilterEnabled)
		assert.Equal(t, []string{"STL_SORT"}, hitHook.observedInput.ScalarIndexTypes(102))

		optimized, err := OptimizeSearchParams(context.Background(), hitReq, hitHook, 8, false, func(int64) int64 { return 768 }, "HNSW")
		require.NoError(t, err)
		var hitPlan planpb.PlanNode
		require.NoError(t, proto.Unmarshal(optimized.GetReq().GetSerializedExprPlan(), &hitPlan))
		assert.Empty(t, hitPlan.GetVectorAnns().GetQueryInfo().GetHints())
		var hitParams map[string]any
		require.NoError(t, json.Unmarshal([]byte(hitPlan.GetVectorAnns().GetQueryInfo().GetSearchParams()), &hitParams))
		assert.Equal(t, true, hitParams[common.AutoInFilterKey])
		assert.Equal(t, float64(24), hitParams[common.AutoInFilterSampleRowsKey])
		assert.NotContains(t, hitParams, "hints")
		assert.Equal(t, float64(120), hitParams["ef"])

		// Removed "iterative_filter" (top-level or JSON-nested) and non-string JSON hints stay untouched
		// in ResolveSearchFilterStrategy and are rejected by OptimizeSearchParams before queryHook.Run can erase them.
		for _, badInfo := range []*planpb.QueryInfo{
			{Topk: 100, GroupByFieldId: -1, Hints: "iterative_filter", SearchParams: `{"level":1}`},
			{Topk: 100, GroupByFieldId: -1, SearchParams: `{"level":1,"hints":"iterative_filter"}`},
			{Topk: 100, GroupByFieldId: -1, SearchParams: `{"level":1,"hints":123}`},
		} {
			removedReq := makeSearchReqWithPlan(t, &planpb.VectorANNS{
				VectorType: planpb.VectorType_FloatVector,
				FieldId:    101,
				Predicates: pred,
				QueryInfo:  badInfo,
			})
			skipRemoved, err := ResolveSearchFilterStrategy(context.Background(), removedReq, hitHook, "HNSW", scalarFn)
			require.NoError(t, err)
			assert.False(t, skipRemoved)
			var removedPlan planpb.PlanNode
			require.NoError(t, proto.Unmarshal(removedReq.GetReq().GetSerializedExprPlan(), &removedPlan))
			assert.Equal(t, badInfo.GetHints(), removedPlan.GetVectorAnns().GetQueryInfo().GetHints())
			assert.Equal(t, badInfo.GetSearchParams(), removedPlan.GetVectorAnns().GetQueryInfo().GetSearchParams())

			_, optErr := OptimizeSearchParams(context.Background(), removedReq, hitHook, 8, false, func(int64) int64 { return 768 }, "HNSW")
			require.Error(t, optErr)
			assert.ErrorContains(t, optErr, "not supported")
		}

		// 2. Whitelist miss overrides explicit "in_filter" hint -> clears hint and runs Pre
		missHook := &fakePolicyQueryHook{allowAutoInFilter: false}
		missReq := makeSearchReqWithPlan(t, &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector,
			FieldId:    101,
			Predicates: pred,
			QueryInfo:  &planpb.QueryInfo{Topk: 100, GroupByFieldId: -1, Hints: "in_filter", SearchParams: `{"level":1,"hints":"in_filter"}`},
		})
		skipTwoStage, err = ResolveSearchFilterStrategy(context.Background(), missReq, missHook, "HNSW", scalarFn)
		require.NoError(t, err)
		assert.False(t, skipTwoStage)
		var missPlan planpb.PlanNode
		require.NoError(t, proto.Unmarshal(missReq.GetReq().GetSerializedExprPlan(), &missPlan))
		assert.Empty(t, missPlan.GetVectorAnns().GetQueryInfo().GetHints())
		assert.NotContains(t, missPlan.GetVectorAnns().GetQueryInfo().GetSearchParams(), "hints")
		assert.NotContains(t, missPlan.GetVectorAnns().GetQueryInfo().GetSearchParams(), common.AutoInFilterKey)
	})

	t.Run("hybrid SubReqs sanitization and ActiveInFilterHook fallback when AutoIndexConfig.Enable=false", func(t *testing.T) {
		subReq := makeSearchReqWithPlan(t, &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector,
			FieldId:    101,
			Predicates: pred,
			QueryInfo:  &planpb.QueryInfo{Topk: 50, GroupByFieldId: -1, SearchParams: `{"ef":128,"__auto_in_filter":true,"__auto_in_filter_sample_rows":999}`},
		})
		hybrid := &querypb.SearchRequest{
			Req: &internalpb.SearchRequest{
				IsAdvanced: true,
				SubReqs: []*internalpb.SubSearchRequest{
					{SerializedExprPlan: subReq.GetReq().GetSerializedExprPlan()},
				},
			},
		}
		skip, err := ResolveSearchFilterStrategy(context.Background(), hybrid, nil, "HNSW", nil)
		require.NoError(t, err)
		assert.False(t, skip)
		var sanitized planpb.PlanNode
		require.NoError(t, proto.Unmarshal(hybrid.GetReq().GetSubReqs()[0].GetSerializedExprPlan(), &sanitized))
		assert.NotContains(t, sanitized.GetVectorAnns().GetQueryInfo().GetSearchParams(), "__auto_in_filter")

		SetActiveInFilterHookForTest(nil)
		t.Cleanup(func() { SetActiveInFilterHookForTest(nil) })
		assert.Nil(t, ActiveInFilterHook())

		require.NoError(t, pt.Save(pt.AutoIndexConfig.Enable.Key, "false"))
		require.NoError(t, pt.Save(pt.AutoIndexConfig.AutoFilterStrategyEnable.Key, "true"))
		unconfiguredHook := &fakePolicyQueryHook{
			allowAutoInFilter: true,
			sampleRows:        24,
			initErr:           errors.New("empty autoindex search config"),
		}
		require.Error(t, InitQueryHook(unconfiguredHook))
		assert.Equal(t, extension.InFilterQueryHook(unconfiguredHook), ActiveInFilterHook())

		standaloneReq := makeSearchReqWithPlan(t, &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector,
			FieldId:    101,
			Predicates: pred,
			QueryInfo:  &planpb.QueryInfo{Topk: 50, GroupByFieldId: -1, SearchParams: `{"ef":64}`},
		})
		skipWhenAutoIndexOff, err := ResolveSearchFilterStrategy(context.Background(), standaloneReq, nil, "HNSW", nil)
		require.NoError(t, err)
		assert.True(t, skipWhenAutoIndexOff)

		// When AutoIndexConfig.Enable=true, an Init failure clears ActiveInFilterHook.
		require.NoError(t, pt.Save(pt.AutoIndexConfig.Enable.Key, "true"))
		require.Error(t, InitQueryHook(unconfiguredHook))
		assert.Nil(t, ActiveInFilterHook())
	})

	t.Run("plan with index_hints bypasses auto in_filter and preserves two-stage search", func(t *testing.T) {
		require.NoError(t, pt.Save(pt.AutoIndexConfig.Enable.Key, "true"))
		require.NoError(t, pt.Save(pt.AutoIndexConfig.AutoFilterStrategyEnable.Key, "true"))

		hook := &fakePolicyQueryHook{allowAutoInFilter: true}
		planNode := &planpb.PlanNode{
			Node: &planpb.PlanNode_VectorAnns{
				VectorAnns: &planpb.VectorANNS{
					VectorType: planpb.VectorType_FloatVector,
					FieldId:    101,
					Predicates: pred,
					QueryInfo: &planpb.QueryInfo{
						Topk:           100,
						GroupByFieldId: -1,
						SearchParams:   `{"level":1,"__auto_in_filter":true,"__auto_in_filter_sample_rows":64}`,
					},
				},
			},
			PlanOptions: &planpb.PlanOption{
				IndexHints: []*planpb.IndexHint{
					{FieldId: 102, IndexId: 9001, IndexName: "idx_title_ngram"},
				},
				IndexHintStrict: true,
			},
		}
		raw, err := proto.Marshal(planNode)
		require.NoError(t, err)
		req := &querypb.SearchRequest{
			Req: &internalpb.SearchRequest{
				CollectionID:       1001,
				Topk:               100,
				SearchType:         internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER,
				SerializedExprPlan: raw,
			},
			TotalChannelNum: 1,
		}

		skipTwoStage, err := ResolveSearchFilterStrategy(context.Background(), req, hook, "HNSW", nil)
		require.NoError(t, err)
		assert.False(t, skipTwoStage)
		assert.Nil(t, hook.observedInput)
		assert.True(t, ShouldUseTwoStageSearch(req, 8))

		var outPlan planpb.PlanNode
		require.NoError(t, proto.Unmarshal(req.GetReq().GetSerializedExprPlan(), &outPlan))
		assert.NotContains(t, outPlan.GetVectorAnns().GetQueryInfo().GetSearchParams(), common.AutoInFilterKey)
		assert.NotContains(t, outPlan.GetVectorAnns().GetQueryInfo().GetSearchParams(), common.AutoInFilterSampleRowsKey)
		require.Len(t, outPlan.GetPlanOptions().GetIndexHints(), 1)
		assert.True(t, outPlan.GetPlanOptions().GetIndexHintStrict())
	})
}
