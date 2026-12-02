package optimizers

import (
	"context"
	"encoding/json"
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
	observedInput      *extension.FilterStrategyInput
	lastRunParams      map[string]any
	policyRaw          string
}

func (f *fakePolicyQueryHook) Run(params map[string]any) error {
	f.lastRunParams = params
	params[common.SearchParamKey] = `{"ef":120}`
	return nil
}
func (f *fakePolicyQueryHook) Init(string) error                        { return nil }
func (f *fakePolicyQueryHook) InitTuningConfig(map[string]string) error { return nil }
func (f *fakePolicyQueryHook) DeleteTuningConfig(string) error          { return nil }
func (f *fakePolicyQueryHook) CalculateEffectiveSegmentNum(rowCounts []int64, _ int64) int {
	return len(rowCounts)
}
func (f *fakePolicyQueryHook) InitFilterPolicy(raw string) error {
	f.policyRaw = raw
	return nil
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
func (f *fakePolicyQueryHook) DecideSegmentIterative(in extension.SegmentFilterSampleInput) extension.SegmentFilterDecision {
	if in.FilterRatio > 0.90 {
		return extension.SegmentFilterDecision{UseIterative: false}
	}
	return extension.SegmentFilterDecision{UseIterative: true, Ef: in.BaseEf * 2}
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

	t.Run("whitelist hit sets auto_iterative, bypasses TwoStage, and survives OptimizeSearchParams", func(t *testing.T) {
		hook := &fakePolicyQueryHook{allowAutoIterative: true}
		req := makeSearchReqWithPlan(t, &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector,
			FieldId:    101,
			Predicates: pred,
			QueryInfo:  &planpb.QueryInfo{Topk: 100, GroupByFieldId: -1, SearchParams: `{"level":1}`},
		})
		skipTwoStage, err := ResolveSearchFilterStrategy(context.Background(), req, hook, "HNSW", func(int64) string { return "" })
		require.NoError(t, err)
		assert.True(t, skipTwoStage)
		assert.False(t, ShouldUseTwoStageSearch(req, 8))
		require.NotNil(t, hook.observedInput)
		assert.Equal(t, "HNSW", hook.observedInput.IndexType)
		require.NotNil(t, hook.observedInput.Anns)

		optimized, err := OptimizeSearchParams(context.Background(), req, hook, 8, false, func(int64) int64 { return 768 }, "HNSW")
		require.NoError(t, err)
		assert.Equal(t, true, hook.lastRunParams[common.AutoIterativeFilterKey])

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
		skipTwoStage, err := ResolveSearchFilterStrategy(context.Background(), req, hook, "HNSW", func(fieldID int64) string {
			if fieldID == 102 {
				return "STL_SORT"
			}
			return ""
		})
		require.NoError(t, err)
		assert.False(t, skipTwoStage)
		assert.True(t, ShouldUseTwoStageSearch(req, 8))
		require.NotNil(t, hook.observedInput)
		assert.Equal(t, "STL_SORT", hook.observedInput.ScalarIndexTypeFunc(102))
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
		assert.False(t, ShouldUseTwoStageSearch(req, 8))
		assert.Nil(t, hook.observedInput)
	})
}
