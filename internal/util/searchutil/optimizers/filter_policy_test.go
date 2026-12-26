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

		// 1. Whitelist hit overrides explicit "disable" / "iterative_filter" hint -> runs auto in_filter
		hitHook := &fakePolicyQueryHook{allowAutoInFilter: true}
		hitReq := makeSearchReqWithPlan(t, &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector,
			FieldId:    101,
			Predicates: pred,
			QueryInfo:  &planpb.QueryInfo{Topk: 100, GroupByFieldId: -1, Hints: "iterative_filter", SearchParams: `{"level":1,"hints":"disable"}`},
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
}

func TestBuiltinOssUnindexedStringInFilterPolicy(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	SetActiveInFilterHookForTest(nil)
	t.Cleanup(func() { SetActiveInFilterHookForTest(nil) })

	oldAutoIndex := pt.AutoIndexConfig.Enable.GetValue()
	oldAutoFilter := pt.AutoIndexConfig.AutoFilterStrategyEnable.GetValue()
	oldBuiltinEnable := pt.QueryNodeCfg.BuiltinInFilterEnable.GetValue()
	oldBuiltinMaxRatio := pt.QueryNodeCfg.BuiltinInFilterMaxRatio.GetValue()
	t.Cleanup(func() {
		_ = pt.Save(pt.AutoIndexConfig.Enable.Key, oldAutoIndex)
		_ = pt.Save(pt.AutoIndexConfig.AutoFilterStrategyEnable.Key, oldAutoFilter)
		_ = pt.Save(pt.QueryNodeCfg.BuiltinInFilterEnable.Key, oldBuiltinEnable)
		_ = pt.Save(pt.QueryNodeCfg.BuiltinInFilterMaxRatio.Key, oldBuiltinMaxRatio)
	})
	require.NoError(t, pt.Save(pt.AutoIndexConfig.Enable.Key, "false"))
	require.NoError(t, pt.Save(pt.AutoIndexConfig.AutoFilterStrategyEnable.Key, "false"))
	require.NoError(t, pt.Save(pt.QueryNodeCfg.BuiltinInFilterEnable.Key, "true"))
	require.NoError(t, pt.Save(pt.QueryNodeCfg.BuiltinInFilterMaxRatio.Key, "0.70"))

	strUnary := func(fid int64, dt schemapb.DataType, op planpb.OpType, val string, isPK bool) *planpb.Expr {
		return &planpb.Expr{
			Expr: &planpb.Expr_UnaryRangeExpr{
				UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo: &planpb.ColumnInfo{FieldId: fid, DataType: dt, IsPrimaryKey: isPK},
					Op:         op,
					Value:      &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: val}},
				},
			},
		}
	}
	strBetween := &planpb.Expr{
		Expr: &planpb.Expr_BinaryRangeExpr{
			BinaryRangeExpr: &planpb.BinaryRangeExpr{
				ColumnInfo:     &planpb.ColumnInfo{FieldId: 102, DataType: schemapb.DataType_VarChar},
				LowerInclusive: true,
				UpperInclusive: false,
				LowerValue:     &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "cat_a"}},
				UpperValue:     &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "cat_m"}},
			},
		},
	}
	strTerm := &planpb.Expr{
		Expr: &planpb.Expr_TermExpr{
			TermExpr: &planpb.TermExpr{
				ColumnInfo: &planpb.ColumnInfo{FieldId: 102, DataType: schemapb.DataType_String},
				Values: []*planpb.GenericValue{
					{Val: &planpb.GenericValue_StringVal{StringVal: "a"}},
					{Val: &planpb.GenericValue_StringVal{StringVal: "b"}},
				},
			},
		},
	}
	strNull := &planpb.Expr{
		Expr: &planpb.Expr_NullExpr{
			NullExpr: &planpb.NullExpr{
				ColumnInfo: &planpb.ColumnInfo{FieldId: 102, DataType: schemapb.DataType_VarChar},
				Op:         planpb.NullExpr_IsNotNull,
			},
		},
	}
	intLeaf := &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{
			UnaryRangeExpr: &planpb.UnaryRangeExpr{
				ColumnInfo: &planpb.ColumnInfo{FieldId: 105, DataType: schemapb.DataType_Int64},
				Op:         planpb.OpType_GreaterThan,
			},
		},
	}
	textMatchLeaf := strUnary(106, schemapb.DataType_VarChar, planpb.OpType_TextMatch, "foo", false)
	compareColsLeaf := &planpb.Expr{
		Expr: &planpb.Expr_CompareExpr{
			CompareExpr: &planpb.CompareExpr{
				LeftColumnInfo:  &planpb.ColumnInfo{FieldId: 105, DataType: schemapb.DataType_Int64},
				RightColumnInfo: &planpb.ColumnInfo{FieldId: 107, DataType: schemapb.DataType_Int64},
				Op:              planpb.OpType_LessThan,
			},
		},
	}

	validCompound := &planpb.Expr{
		Expr: &planpb.Expr_BinaryExpr{
			BinaryExpr: &planpb.BinaryExpr{
				Op:   planpb.BinaryExpr_LogicalAnd,
				Left: strUnary(102, schemapb.DataType_VarChar, planpb.OpType_GreaterThan, "m", false),
				Right: &planpb.Expr{
					Expr: &planpb.Expr_BinaryExpr{
						BinaryExpr: &planpb.BinaryExpr{
							Op:    planpb.BinaryExpr_LogicalAnd,
							Left:  intLeaf,
							Right: strNull,
						},
					},
				},
			},
		},
	}
	invalidCompoundWithTextMatch := &planpb.Expr{
		Expr: &planpb.Expr_BinaryExpr{
			BinaryExpr: &planpb.BinaryExpr{
				Op:    planpb.BinaryExpr_LogicalAnd,
				Left:  strUnary(102, schemapb.DataType_VarChar, planpb.OpType_Equal, "foo", false),
				Right: textMatchLeaf,
			},
		},
	}
	invalidCompoundWithCompareCols := &planpb.Expr{
		Expr: &planpb.Expr_BinaryExpr{
			BinaryExpr: &planpb.BinaryExpr{
				Op:    planpb.BinaryExpr_LogicalAnd,
				Left:  strUnary(102, schemapb.DataType_VarChar, planpb.OpType_InnerMatch, "%abc%", false),
				Right: compareColsLeaf,
			},
		},
	}

	for _, tc := range []struct {
		name      string
		indexType string
		expr      *planpb.Expr
		scalarIdx map[int64][]string
		want      bool
	}{
		{"varchar_equal", "HNSW", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_Equal, "cat", false), nil, true},
		{"varchar_not_equal", "HNSW_SQ", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_NotEqual, "cat", false), nil, true},
		{"varchar_gt", "HNSW_PQ", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_GreaterThan, "m", false), nil, true},
		{"varchar_ge", "HNSW_PRQ", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_GreaterEqual, "m", false), nil, true},
		{"varchar_lt", "HNSW_RABITQ", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_LessThan, "m", false), nil, true},
		{"varchar_le", "AUTOINDEX", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_LessEqual, "m", false), nil, true},
		{"varchar_prefix_like", "HNSW", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_PrefixMatch, "abc%", false), nil, true},
		{"varchar_postfix_like", "HNSW", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_PostfixMatch, "%abc", false), nil, true},
		{"varchar_inner_like", "HNSW", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_InnerMatch, "%abc%", false), nil, true},
		{"varchar_multi_like", "HNSW", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_Match, "a%b%c", false), nil, true},
		{"varchar_regex", "HNSW", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_RegexMatch, "^ab.*z$", false), nil, true},
		{"varchar_binary_range", "HNSW", strBetween, nil, true},
		{"string_term_in", "HNSW", strTerm, nil, true},
		{"negated_string_in", "HNSW", &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: strTerm}}}, nil, true},
		{"compound_str_gt_and_indexed_int_and_null", "HNSW", validCompound, map[int64][]string{105: {"STL_SORT"}}, true},
		{"indexed_stlsort_excluded", "HNSW", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_Equal, "cat", false), map[int64][]string{102: {"STL_SORT"}}, false},
		{"indexed_inverted_like_excluded", "HNSW", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_InnerMatch, "%abc%", false), map[int64][]string{102: {"INVERTED"}}, false},
		{"indexed_ngram_excluded", "HNSW", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_InnerMatch, "%abc%", false), map[int64][]string{102: {"NGRAM"}}, false},
		{"pk_varchar_excluded", "HNSW", strUnary(100, schemapb.DataType_VarChar, planpb.OpType_Equal, "pk_1", true), nil, false},
		{"standalone_null_excluded", "HNSW", strNull, nil, false},
		{"pure_numeric_excluded", "HNSW", intLeaf, nil, false},
		{"compound_with_text_match_excluded", "HNSW", invalidCompoundWithTextMatch, nil, false},
		{"compound_with_col_compare_excluded", "HNSW", invalidCompoundWithCompareCols, nil, false},
		{"ivf_flat_excluded", "IVF_FLAT", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_Equal, "cat", false), nil, false},
		{"diskann_excluded", "DISKANN", strUnary(102, schemapb.DataType_VarChar, planpb.OpType_InnerMatch, "%abc%", false), nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := makeSearchReqWithPlan(t, &planpb.VectorANNS{
				VectorType: planpb.VectorType_FloatVector,
				FieldId:    101,
				Predicates: tc.expr,
				QueryInfo:  &planpb.QueryInfo{Topk: 20, GroupByFieldId: -1, SearchParams: `{"ef":64}`},
			})
			var scalarFn func(int64) []string
			if tc.scalarIdx != nil {
				scalarFn = func(fid int64) []string { return tc.scalarIdx[fid] }
			}
			got, err := ResolveSearchFilterStrategy(context.Background(), req, nil, tc.indexType, scalarFn)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)

			var outPlan planpb.PlanNode
			require.NoError(t, proto.Unmarshal(req.GetReq().GetSerializedExprPlan(), &outPlan))
			sp := outPlan.GetVectorAnns().GetQueryInfo().GetSearchParams()
			if tc.want {
				assert.Contains(t, sp, `"__auto_in_filter":true`)
				// Sample row count is delegated to C++ OffsetPredicate::SampleFilterRatio default.
				assert.NotContains(t, sp, common.AutoInFilterSampleRowsKey)
			} else {
				assert.NotContains(t, sp, common.AutoInFilterKey)
			}
		})
	}

	// 2. Explicit hints ("disable", "iterative_filter", "in_filter") take precedence over built-in default
	for _, tc := range []struct {
		hint     string
		wantSkip bool
	}{
		{"disable", false},
		{"iterative_filter", false},
		{"in_filter", true},
	} {
		req := makeSearchReqWithPlan(t, &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector,
			FieldId:    101,
			Predicates: validCompound,
			QueryInfo:  &planpb.QueryInfo{Topk: 20, GroupByFieldId: -1, Hints: tc.hint, SearchParams: `{"ef":64}`},
		})
		got, err := ResolveSearchFilterStrategy(context.Background(), req, nil, "HNSW", nil)
		require.NoError(t, err)
		assert.Equal(t, tc.wantSkip, got, "hint=%s", tc.hint)
	}

	// 3. When an external InFilterQueryHook is registered (closed-source plugin) with autoFilterStrategy.enable=false,
	//    empty hint stays strictly on Pre-Filter even for unindexed VarChar predicates.
	externalHook := &fakePolicyQueryHook{allowAutoInFilter: true}
	closedReq := makeSearchReqWithPlan(t, &planpb.VectorANNS{
		VectorType: planpb.VectorType_FloatVector,
		FieldId:    101,
		Predicates: strUnary(102, schemapb.DataType_VarChar, planpb.OpType_Equal, "cat", false),
		QueryInfo:  &planpb.QueryInfo{Topk: 20, GroupByFieldId: -1, SearchParams: `{"ef":64}`},
	})
	skipClosed, err := ResolveSearchFilterStrategy(context.Background(), closedReq, externalHook, "HNSW", nil)
	require.NoError(t, err)
	assert.False(t, skipClosed)

	// 4. Built-in segment guardrails: 0.70 threshold, >= 20000 segment rows, >= 20*topK expected matches, and hot reload
	assert.True(t, EvaluateBuiltinSegmentInFilter(extension.SegmentInFilterInput{SampledFilterRatio: 0.0, SegmentRows: 500000, TopK: 100}))
	assert.True(t, EvaluateBuiltinSegmentInFilter(extension.SegmentInFilterInput{SampledFilterRatio: 0.70, SegmentRows: 500000, TopK: 100}))
	assert.False(t, EvaluateBuiltinSegmentInFilter(extension.SegmentInFilterInput{SampledFilterRatio: 0.71, SegmentRows: 500000, TopK: 100}))
	assert.False(t, EvaluateBuiltinSegmentInFilter(extension.SegmentInFilterInput{SampledFilterRatio: 0.20, SegmentRows: 19999, TopK: 10}))
	assert.False(t, EvaluateBuiltinSegmentInFilter(extension.SegmentInFilterInput{SampledFilterRatio: 0.65, SegmentRows: 50000, TopK: 1000}))

	require.NoError(t, pt.Save(pt.QueryNodeCfg.BuiltinInFilterMaxRatio.Key, "0.80"))
	assert.True(t, EvaluateBuiltinSegmentInFilter(extension.SegmentInFilterInput{SampledFilterRatio: 0.78, SegmentRows: 500000, TopK: 100}))
	assert.False(t, EvaluateBuiltinSegmentInFilter(extension.SegmentInFilterInput{SampledFilterRatio: 0.82, SegmentRows: 500000, TopK: 100}))

	require.NoError(t, pt.Save(pt.QueryNodeCfg.BuiltinInFilterEnable.Key, "false"))
	assert.False(t, EvaluateBuiltinSegmentInFilter(extension.SegmentInFilterInput{SampledFilterRatio: 0.20, SegmentRows: 500000, TopK: 100}))
}
