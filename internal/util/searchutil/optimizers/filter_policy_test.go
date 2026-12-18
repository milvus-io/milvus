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
	"errors"
	"testing"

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
	allowAutoIterative bool
	sampleRows         int32
	initErr            error
	observedInput      *extension.FilterStrategyInput
	lastRunParams      map[string]any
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

func (f *fakePolicyQueryHook) ShouldUseAutoIterative(input extension.FilterStrategyInput) (bool, int32) {
	copied := input
	f.observedInput = &copied
	rows := f.sampleRows
	if rows <= 0 {
		rows = 20
	}
	return f.allowAutoIterative, rows
}

func (f *fakePolicyQueryHook) DecideSegmentIterative(in extension.SegmentIterativeInput) (bool, float64) {
	if in.SampledFilterRatio > 0.90 {
		return false, 0
	}
	return true, 2.0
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
	oldEnable := pt.AutoIndexConfig.Enable.GetValue()
	oldTwoStage := pt.AutoIndexConfig.TwoStageSearchEnabled.GetValue()
	oldMinSegs := pt.AutoIndexConfig.TwoStageSearchMinNumSegments.GetValue()
	oldMinTopk := pt.AutoIndexConfig.TwoStageSearchMinTopk.GetValue()
	t.Cleanup(func() {
		_ = pt.Save(pt.AutoIndexConfig.Enable.Key, oldEnable)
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

	t.Run("whitelist hit sets auto_iterative, forwards ScalarIndexTypes, bypasses TwoStage, and survives OptimizeSearchParams", func(t *testing.T) {
		hook := &fakePolicyQueryHook{allowAutoIterative: true}
		req := makeSearchReqWithPlan(t, &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector,
			FieldId:    101,
			Predicates: pred,
			QueryInfo:  &planpb.QueryInfo{Topk: 100, GroupByFieldId: -1, SearchParams: `{"level":1}`},
		})
		scalarFn := func(fid int64) []string {
			if fid == 102 {
				return []string{"STL_SORT"}
			}
			return nil
		}
		skipTwoStage, err := ResolveSearchFilterStrategy(context.Background(), req, hook, "HNSW", scalarFn)
		require.NoError(t, err)
		assert.True(t, skipTwoStage)
		require.NotNil(t, hook.observedInput)
		assert.Equal(t, "HNSW", hook.observedInput.IndexType)
		require.NotNil(t, hook.observedInput.ScalarIndexTypes)
		assert.Equal(t, []string{"STL_SORT"}, hook.observedInput.ScalarIndexTypes(102))
		require.NotNil(t, hook.observedInput.Anns)

		optimized, err := OptimizeSearchParams(context.Background(), req, hook, 8, false, func(int64) int64 { return 768 }, "HNSW")
		require.NoError(t, err)
		assert.Equal(t, true, hook.lastRunParams[common.WithFilterKey])

		var outPlan planpb.PlanNode
		require.NoError(t, proto.Unmarshal(optimized.GetReq().GetSerializedExprPlan(), &outPlan))
		var outParams map[string]any
		require.NoError(t, json.Unmarshal([]byte(outPlan.GetVectorAnns().GetQueryInfo().GetSearchParams()), &outParams))
		assert.Equal(t, true, outParams[common.AutoIterativeFilterKey])
		assert.Equal(t, float64(20), outParams[common.AutoIterativeSampleRowsKey])
		assert.Equal(t, float64(120), outParams["ef"])
	})

	t.Run("whitelist miss strips spoofed flag and preserves TwoStage eligibility", func(t *testing.T) {
		hook := &fakePolicyQueryHook{allowAutoIterative: false}
		req := makeSearchReqWithPlan(t, &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector,
			FieldId:    101,
			Predicates: pred,
			QueryInfo:  &planpb.QueryInfo{Topk: 100, GroupByFieldId: -1, SearchParams: `{"level":1,"__auto_iterative_filter":true}`},
		})
		skipTwoStage, err := ResolveSearchFilterStrategy(context.Background(), req, hook, "HNSW", nil)
		require.NoError(t, err)
		assert.False(t, skipTwoStage)
		assert.True(t, ShouldUseTwoStageSearch(req, 8))
	})

	t.Run("explicit inner-iterative hint bypasses TwoStage directly", func(t *testing.T) {
		hook := &fakePolicyQueryHook{allowAutoIterative: false}
		req := makeSearchReqWithPlan(t, &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector,
			FieldId:    101,
			Predicates: pred,
			QueryInfo:  &planpb.QueryInfo{Topk: 100, GroupByFieldId: -1, Hints: "inner-iterative", SearchParams: `{"level":1}`},
		})
		skipTwoStage, err := ResolveSearchFilterStrategy(context.Background(), req, hook, "HNSW", nil)
		require.NoError(t, err)
		assert.True(t, skipTwoStage)
		assert.Nil(t, hook.observedInput)
	})

	t.Run("explicit JSON inner-iterative survives OptimizeSearchParams and composes with global refine", func(t *testing.T) {
		oldRefine := pt.AutoIndexConfig.GlobalRefineEnable.GetValue()
		t.Cleanup(func() { _ = pt.Save(pt.AutoIndexConfig.GlobalRefineEnable.Key, oldRefine) })
		require.NoError(t, pt.Save(pt.AutoIndexConfig.GlobalRefineEnable.Key, "true"))

		hook := &fakePolicyQueryHook{allowAutoIterative: false}
		req := makeSearchReqWithPlan(t, &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector,
			FieldId:    101,
			Predicates: pred,
			QueryInfo:  &planpb.QueryInfo{Topk: 100, GroupByFieldId: -1, SearchParams: `{"level":1,"hints":"inner-iterative","__auto_iterative_filter":true}`},
		})
		skipTwoStage, err := ResolveSearchFilterStrategy(context.Background(), req, hook, "HNSW", nil)
		require.NoError(t, err)
		assert.True(t, skipTwoStage)

		optimized, err := OptimizeSearchParams(context.Background(), req, hook, 4, false, func(int64) int64 { return 768 }, "HNSW")
		require.NoError(t, err)
		assert.Contains(t, hook.lastRunParams, common.SearchTopkRatioKey)
		assert.Contains(t, hook.lastRunParams, common.RefineTopkRatioKey)

		var outPlan planpb.PlanNode
		require.NoError(t, proto.Unmarshal(optimized.GetReq().GetSerializedExprPlan(), &outPlan))
		assert.Equal(t, "inner-iterative", outPlan.GetVectorAnns().GetQueryInfo().GetHints())
		assert.NotContains(t, outPlan.GetVectorAnns().GetQueryInfo().GetSearchParams(), common.AutoIterativeFilterKey)
	})

	t.Run("ResolveSearchFilterStrategy strips spoofed keys on hybrid SubReqs and gated ActiveIterativeFilterHook", func(t *testing.T) {
		subReq := makeSearchReqWithPlan(t, &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector,
			FieldId:    101,
			Predicates: pred,
			QueryInfo:  &planpb.QueryInfo{Topk: 50, GroupByFieldId: -1, SearchParams: `{"ef":128,"__auto_iterative_filter":true,"__auto_iterative_sample_rows":999}`},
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
		assert.NotContains(t, sanitized.GetVectorAnns().GetQueryInfo().GetSearchParams(), "__auto_iterative_")

		SetActiveIterativeFilterHookForTest(nil)
		t.Cleanup(func() { SetActiveIterativeFilterHookForTest(nil) })
		assert.Nil(t, ActiveIterativeFilterHook())
		hook := &fakePolicyQueryHook{allowAutoIterative: true}
		require.NoError(t, InitQueryHook(hook))
		assert.Equal(t, extension.IterativeFilterQueryHook(hook), ActiveIterativeFilterHook())
		// Iterative policy remains active even when AutoIndexConfig.Enable=false and
		// AutoIndex search config is empty/unconfigured (causing hook.Init to fail and
		// callers to pass a nil tuning queryHook).
		require.NoError(t, pt.Save(pt.AutoIndexConfig.Enable.Key, "false"))
		unconfiguredHook := &fakePolicyQueryHook{
			allowAutoIterative: true,
			sampleRows:         24,
			initErr:            errors.New("empty autoindex search config"),
		}
		require.Error(t, InitQueryHook(unconfiguredHook))
		assert.Equal(t, extension.IterativeFilterQueryHook(unconfiguredHook), ActiveIterativeFilterHook())

		standaloneReq := makeSearchReqWithPlan(t, &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector,
			FieldId:    101,
			Predicates: pred,
			QueryInfo:  &planpb.QueryInfo{Topk: 50, GroupByFieldId: -1, SearchParams: `{"ef":64}`},
		})
		skipWhenAutoIndexOff, err := ResolveSearchFilterStrategy(context.Background(), standaloneReq, nil, "HNSW", nil)
		require.NoError(t, err)
		assert.True(t, skipWhenAutoIndexOff)
		var standalonePlan planpb.PlanNode
		require.NoError(t, proto.Unmarshal(standaloneReq.GetReq().GetSerializedExprPlan(), &standalonePlan))
		assert.Contains(t, standalonePlan.GetVectorAnns().GetQueryInfo().GetSearchParams(), common.AutoIterativeFilterKey)

		// When AutoIndexConfig.Enable=true, an Init failure clears ActiveIterativeFilterHook.
		require.NoError(t, pt.Save(pt.AutoIndexConfig.Enable.Key, "true"))
		require.Error(t, InitQueryHook(unconfiguredHook))
		assert.Nil(t, ActiveIterativeFilterHook())
	})
}
