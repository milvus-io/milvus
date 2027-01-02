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

package dql

import (
	"context"
	"strconv"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/membership/sbbf"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/tests/touchstone"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestWrapPlanCreationError(t *testing.T) {
	// This helper is on the shared Query/Search/Delete expression path, so its
	// projection is a public contract: REST, Go SDK and Delete cases assert
	// 1100 and match on the parameter/argument keywords. Pin both the code and
	// the preserved cause -- returning the parser's 2201 verbatim broke E2E and
	// the Go SDK geometry cases.
	t.Run("keeps ordinary parser failures parameter invalid", func(t *testing.T) {
		cause := merr.WrapErrQueryPlanMsg("invalid expression")
		err := WrapPlanCreationError(cause, "failed to create query plan")
		require.Error(t, err)
		assert.ErrorIs(t, err, cause)
		// The cause survives in the chain even though the projected code is 1100.
		assert.ErrorIs(t, err, merr.ErrQueryPlan)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Equal(t, int32(1100), merr.Code(err))
		assert.Equal(t, "failed to create query plan: invalid expression: query plan failed: invalid parameter", err.Error())
		// The geometry cases match on this keyword.
		assert.Contains(t, err.Error(), "parameter")
	})

	t.Run("delete keeps its InputError classification", func(t *testing.T) {
		cause := merr.WrapErrQueryPlanMsg("invalid expression")
		err := WrapPlanCreationError(cause, "failed to create delete plan")
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrQueryPlan)
		assert.Equal(t, int32(1100), merr.Code(err))
		assert.Equal(t, merr.InputError, merr.GetErrorType(err))
	})

	t.Run("preserves parameter too large", func(t *testing.T) {
		cause := merr.WrapErrParameterTooLarge("membership-filter plan")
		err := WrapPlanCreationError(cause, "failed to create query plan")
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterTooLarge)
		assert.Equal(t, int32(1102), merr.Code(err))
		assert.Equal(t, merr.InputError, merr.GetErrorType(err))
	})
}

func TestPredicateOptimizationPlanFailureRetainsSource(t *testing.T) {
	params := paramtable.Get()
	item := &params.ProxyCfg.EnablePredicateOptimization
	previous := item.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(item.Key, previous)) })
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "v", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}}},
	}})
	require.NoError(t, err)
	for _, caller := range []string{"query", "search", "scorer"} {
		t.Run(caller, func(t *testing.T) {
			call := func() (*planpb.PlanNode, error) {
				if caller == "query" {
					return planparserv2.CreateRetrievePlan(helper, "pk > 7", nil)
				}
				expression := "pk > 7"
				var score *schemapb.FunctionScore
				if caller == "scorer" {
					expression = ""
					score = &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{{Name: "boost", Type: schemapb.FunctionType_Rerank, Params: []*commonpb.KeyValuePair{{Key: "reranker", Value: "boost"}, {Key: "filter", Value: "pk > 7"}, {Key: "weight", Value: "2"}}}}}
				}
				return planparserv2.CreateSearchPlanArgs(helper, expression, "v", &planpb.QueryInfo{Topk: 10, MetricType: "L2", SearchParams: "{}", GroupByFieldId: -1}, nil, score, nil)
			}
			require.NoError(t, params.Save(item.Key, "false"))
			baseline, err := call()
			require.NoError(t, err)
			require.NoError(t, params.Save(item.Key, "true"))
			for _, fault := range []string{"error", "nil candidate"} {
				t.Run(fault, func(t *testing.T) {
					var cause error
					if fault == "error" {
						cause = merr.ErrServiceInternal
					}
					patch := mockey.Mock(orchestration.Optimize).Return((*planpb.Expr)(nil), cause).Build()
					defer patch.UnPatch()
					plan, err := call()
					require.NoError(t, err)
					require.True(t, proto.Equal(baseline, plan))
					require.Greater(t, patch.Times(), 0)
				})
			}
		})
	}
	require.Equal(t, int32(1100), merr.Code(WrapPlanCreationError(merr.ErrServiceInternal, "ordinary parser")))
}

func bloomPlanSizeTestLeaf(blob []byte) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_BloomFilterExpr{
		BloomFilterExpr: &planpb.BloomFilterExpr{FilterBlob: blob},
	}}
}

func roaringPlanSizeTestLeaf(blob []byte) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_RoaringFilterExpr{
		RoaringFilterExpr: &planpb.RoaringFilterExpr{BitmapBlob: blob},
	}}
}

func bloomPlanSizeTestPlan(blob []byte, copies int) *planpb.PlanNode {
	if copies < 1 {
		copies = 1
	}
	predicate := bloomPlanSizeTestLeaf(blob)
	for i := 1; i < copies; i++ {
		predicate = &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{
			BinaryExpr: &planpb.BinaryExpr{
				Op:    planpb.BinaryExpr_LogicalAnd,
				Left:  predicate,
				Right: bloomPlanSizeTestLeaf(blob),
			},
		}}
	}
	return &planpb.PlanNode{Node: &planpb.PlanNode_Query{
		Query: &planpb.QueryPlanNode{Predicates: predicate},
	}}
}

func TestMarshalPlanWithMembershipFilterSizeLimit(t *testing.T) {
	params := paramtable.Get()
	key := params.ProxyCfg.MaxMembershipFilterPlanSize.Key
	t.Cleanup(func() { params.Reset(key) })

	blob := make([]byte, 4*1024)
	repeatedPlan := bloomPlanSizeTestPlan(blob, 3)
	repeatedPlanSize := proto.Size(repeatedPlan)

	t.Run("exact limit succeeds", func(t *testing.T) {
		params.Save(key, strconv.Itoa(repeatedPlanSize))
		serialized, accumulated, err := MarshalPlanWithMembershipFilterSizeLimit(repeatedPlan, 0)
		require.NoError(t, err)
		assert.Len(t, serialized, repeatedPlanSize)
		assert.Equal(t, int64(repeatedPlanSize), accumulated)
	})

	t.Run("repeated reference over limit is input error 1102", func(t *testing.T) {
		params.Save(key, strconv.Itoa(repeatedPlanSize-1))
		serialized, accumulated, err := MarshalPlanWithMembershipFilterSizeLimit(repeatedPlan, 0)
		require.Error(t, err)
		assert.Nil(t, serialized, "the amplified plan must be rejected before proto.Marshal allocates its output")
		assert.Zero(t, accumulated)
		assert.ErrorIs(t, err, merr.ErrParameterTooLarge)
		assert.Equal(t, int32(1102), merr.Code(err))
		assert.Equal(t, merr.InputError, merr.GetErrorType(err))
		assert.False(t, merr.IsRetryableErr(err))
		assert.Contains(t, err.Error(), "proxy.maxMembershipFilterPlanSize")

		status := merr.Status(err)
		assert.Equal(t, int32(1102), status.GetCode())
		assert.False(t, status.GetRetriable())
		_, markedInput := status.GetExtraInfo()[merr.InputErrorFlagKey]
		assert.True(t, markedInput)
	})

	t.Run("hybrid sub-plans share one aggregate budget", func(t *testing.T) {
		singlePlan := bloomPlanSizeTestPlan(blob, 1)
		singlePlanSize := proto.Size(singlePlan)
		params.Save(key, strconv.Itoa(singlePlanSize*2-1))

		first, accumulated, err := MarshalPlanWithMembershipFilterSizeLimit(singlePlan, 0)
		require.NoError(t, err)
		assert.Len(t, first, singlePlanSize)
		assert.Equal(t, int64(singlePlanSize), accumulated)

		second, unchanged, err := MarshalPlanWithMembershipFilterSizeLimit(singlePlan, accumulated)
		require.Error(t, err)
		assert.Nil(t, second)
		assert.Equal(t, accumulated, unchanged)
		assert.ErrorIs(t, err, merr.ErrParameterTooLarge)
	})

	t.Run("roaring filter is included", func(t *testing.T) {
		roaringPlan := &planpb.PlanNode{Node: &planpb.PlanNode_Query{
			Query: &planpb.QueryPlanNode{Predicates: roaringPlanSizeTestLeaf(blob)},
		}}
		params.Save(key, strconv.Itoa(proto.Size(roaringPlan)-1))
		serialized, accumulated, err := MarshalPlanWithMembershipFilterSizeLimit(roaringPlan, 0)
		require.Error(t, err)
		assert.Nil(t, serialized)
		assert.Zero(t, accumulated)
		assert.ErrorIs(t, err, merr.ErrParameterTooLarge)
	})

	t.Run("scorer filters are included", func(t *testing.T) {
		for name, filter := range map[string]*planpb.Expr{
			"bloom":   bloomPlanSizeTestLeaf(blob),
			"roaring": roaringPlanSizeTestLeaf(blob),
			"value_set": {Expr: &planpb.Expr_ValueSetExpr{ValueSetExpr: &planpb.ValueSetExpr{
				ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64},
				ValueBlob:  blob,
			}}},
		} {
			t.Run(name, func(t *testing.T) {
				plan := &planpb.PlanNode{
					Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}},
					Scorers: []*planpb.ScoreFunction{{
						Filter: filter,
					}},
				}
				params.Save(key, strconv.Itoa(proto.Size(plan)-1))
				serialized, accumulated, err := MarshalPlanWithMembershipFilterSizeLimit(plan, 0)
				require.Error(t, err)
				assert.Nil(t, serialized)
				assert.Zero(t, accumulated)
				assert.ErrorIs(t, err, merr.ErrParameterTooLarge)
			})
		}
	})

	t.Run("large non-membership plan is unaffected", func(t *testing.T) {
		nonMembershipPlan := &planpb.PlanNode{
			Node:           &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}},
			OutputFieldIds: make([]int64, 4096),
		}
		params.Save(key, "1")
		serialized, accumulated, err := MarshalPlanWithMembershipFilterSizeLimit(nonMembershipPlan, 0)
		require.NoError(t, err)
		assert.NotEmpty(t, serialized)
		assert.Zero(t, accumulated)
	})
}

func bloomPlanSizeIntegrationFixture(t *testing.T) (*schemaInfo, map[string]*schemapb.TemplateValue) {
	builder, err := sbbf.NewBuilder(3, 0.001)
	require.NoError(t, err)
	for _, value := range []int64{1, 2, 3} {
		builder.AddInt64(value)
	}
	blob := builder.Marshal()

	schema := &schemapb.CollectionSchema{
		Name: "bloom_plan_size_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
			},
		},
	}
	schemaInfo := mustNewSchemaInfo(schema)
	return schemaInfo, map[string]*schemapb.TemplateValue{
		"bf": {Val: &schemapb.TemplateValue_BytesVal{BytesVal: blob}},
	}
}

func bloomPlanSizeSearchParams() []*commonpb.KeyValuePair {
	return []*commonpb.KeyValuePair{
		{Key: AnnsFieldKey, Value: "vec"},
		{Key: TopKKey, Value: "10"},
		{Key: common.MetricTypeKey, Value: metric.L2},
		{Key: ParamsKey, Value: `{"nprobe": 10}`},
	}
}

func TestSearchTaskMembershipFilterPlanSizeLimit(t *testing.T) {
	params := paramtable.Get()
	item := &params.ProxyCfg.EnablePredicateOptimization
	previous := item.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(item.Key, previous)) })
	for _, enabled := range []string{"false", "true"} {
		t.Run(enabled, func(t *testing.T) {
			require.NoError(t, params.Save(item.Key, enabled))
			testSearchTaskMembershipFilterPlanSizeLimit(t)
		})
	}
}

func testSearchTaskMembershipFilterPlanSizeLimit(t *testing.T) {
	params := paramtable.Get()
	key := params.ProxyCfg.MaxMembershipFilterPlanSize.Key
	params.Save(key, "1")
	t.Cleanup(func() { params.Reset(key) })

	ctx := context.Background()
	schema, templateValues := bloomPlanSizeIntegrationFixture(t)

	t.Run("normal search", func(t *testing.T) {
		task := &SearchTask{
			ctx:            ctx,
			collectionName: schema.GetName(),
			SearchRequest: &internalpb.SearchRequest{
				CollectionID: 1,
				DslType:      commonpb.DslType_BoolExprV1,
			},
			request: &milvuspb.SearchRequest{
				CollectionName:     schema.GetName(),
				Dsl:                "membership_match(pk, {bf}, type=bloom)",
				ExprTemplateValues: templateValues,
				SearchParams:       bloomPlanSizeSearchParams(),
			},
			schema: schema,
			tr:     timerecord.NewTimeRecorder("bloom-plan-size-normal-search"),
		}

		err := task.initSearchRequest(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterTooLarge)
		assert.Equal(t, int32(1102), merr.Code(err))
	})

	t.Run("hybrid search", func(t *testing.T) {
		task := &SearchTask{
			ctx:            ctx,
			collectionName: schema.GetName(),
			SearchRequest: &internalpb.SearchRequest{
				CollectionID: 1,
			},
			request: &milvuspb.SearchRequest{
				CollectionName: schema.GetName(),
				SearchParams: []*commonpb.KeyValuePair{
					{Key: LimitKey, Value: "10"},
				},
				SubReqs: []*milvuspb.SubSearchRequest{{
					Nq:                 1,
					Dsl:                "membership_match(pk, {bf}, type=bloom)",
					ExprTemplateValues: templateValues,
					SearchParams:       bloomPlanSizeSearchParams(),
				}},
			},
			schema: schema,
			tr:     timerecord.NewTimeRecorder("bloom-plan-size-hybrid-search"),
		}

		err := task.initAdvancedSearchRequest(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterTooLarge)
		assert.Equal(t, int32(1102), merr.Code(err))
	})

	t.Run("hybrid sub-requests share parser preflight budget", func(t *testing.T) {
		// Make the body large enough that one serialized plan (body plus proto
		// overhead) fits below two body lengths. The first sub-request must pass;
		// the second must be rejected by the shared pre-materialization budget,
		// before it builds another blob-bearing plan.
		builder, err := sbbf.NewBuilder(10_000, 0.01)
		require.NoError(t, err)
		builder.AddInt64(1)
		blob := builder.Marshal()
		bodySize := len(blob) - sbbf.HeaderSize
		require.Greater(t, bodySize, 1024)
		params.Save(key, strconv.Itoa(bodySize*2-1))

		largeTemplateValues := map[string]*schemapb.TemplateValue{
			"bf": {Val: &schemapb.TemplateValue_BytesVal{BytesVal: blob}},
		}
		subReq := func() *milvuspb.SubSearchRequest {
			return &milvuspb.SubSearchRequest{
				Nq:                 1,
				Dsl:                "membership_match(pk, {bf})",
				ExprTemplateValues: largeTemplateValues,
				SearchParams:       bloomPlanSizeSearchParams(),
			}
		}
		task := &SearchTask{
			ctx:            ctx,
			collectionName: schema.GetName(),
			SearchRequest: &internalpb.SearchRequest{
				CollectionID: 1,
			},
			request: &milvuspb.SearchRequest{
				CollectionName: schema.GetName(),
				SearchParams: []*commonpb.KeyValuePair{
					{Key: LimitKey, Value: "10"},
				},
				SubReqs: []*milvuspb.SubSearchRequest{subReq(), subReq()},
			},
			schema: schema,
			tr:     timerecord.NewTimeRecorder("membership-preflight-hybrid-search"),
		}

		err = task.initAdvancedSearchRequest(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterTooLarge)
		assert.Equal(t, int32(1102), merr.Code(err))
		assert.Contains(t, err.Error(), "before plan materialization")
		assert.Contains(t, err.Error(), "proxy.maxMembershipFilterPlanSize")
	})
}

func TestQueryTaskMembershipFilterPlanSizeLimit(t *testing.T) {
	params := paramtable.Get()
	item := &params.ProxyCfg.EnablePredicateOptimization
	previous := item.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(item.Key, previous)) })
	for _, enabled := range []string{"false", "true"} {
		t.Run(enabled, func(t *testing.T) {
			require.NoError(t, params.Save(item.Key, enabled))
			testQueryTaskMembershipFilterPlanSizeLimit(t)
		})
	}
}

func testQueryTaskMembershipFilterPlanSizeLimit(t *testing.T) {
	params := paramtable.Get()
	key := params.ProxyCfg.MaxMembershipFilterPlanSize.Key
	params.Save(key, "1")
	t.Cleanup(func() { params.Reset(key) })

	ctx := context.Background()
	schema, templateValues := bloomPlanSizeIntegrationFixture(t)
	cache := newTestCache()
	mockTest(t, (*metacache.MetaCache).GetCollectionID, int64(1), nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: schema}, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schema, nil)
	task := &QueryTask{
		baseTask: baseTask{
			MetaCache: cache,
		},
		ctx: ctx,
		RetrieveRequest: &internalpb.RetrieveRequest{
			Base:       &commonpb.MsgBase{},
			QueryLabel: "query",
		},
		request: &milvuspb.QueryRequest{
			CollectionName:     schema.GetName(),
			Expr:               "membership_match(pk, {bf}, type=bloom)",
			ExprTemplateValues: templateValues,
		},
	}

	err := task.PreExecute(ctx)
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrParameterTooLarge)
	assert.Equal(t, int32(1102), merr.Code(err))
	assert.Equal(t, merr.InputError, merr.GetErrorType(err))
}

func TestPredicateOptimizationExportedPlanSizeLimit(t *testing.T) {
	params := paramtable.Get()
	for _, item := range []*paramtable.ParamItem{&params.ProxyCfg.EnablePredicateOptimization, &params.ProxyCfg.MaxMembershipFilterPlanSize} {
		previous := item.GetValue()
		t.Cleanup(func() { require.NoError(t, params.Save(item.Key, previous)) })
	}
	_, values := bloomPlanSizeIntegrationFixture(t)
	helper, err := typeutil.CreateSchemaHelper(touchstone.Schema("guard", false))
	require.NoError(t, err)
	score := &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{{
		Type:   schemapb.FunctionType_Rerank,
		Params: []*commonpb.KeyValuePair{{Key: "reranker", Value: "boost"}, {Key: "filter", Value: "membership_match(pk, {bf}, type=bloom)"}, {Key: "weight", Value: "2"}},
	}}}
	score.Functions = append(score.Functions, proto.Clone(score.Functions[0]).(*schemapb.FunctionSchema))
	var legacySize int
	for _, enabled := range []string{"false", "true"} {
		t.Run(enabled, func(t *testing.T) {
			require.NoError(t, params.Save(params.ProxyCfg.EnablePredicateOptimization.Key, enabled))
			require.NoError(t, params.Reset(params.ProxyCfg.MaxMembershipFilterPlanSize.Key))
			plan, err := planparserv2.CreateSearchPlan(helper, touchstone.Query, "vector", &planpb.QueryInfo{GroupByFieldId: -1, Topk: 10}, values, score)
			require.NoError(t, err)
			plan.OutputFieldIds = []int64{100, 101, 102}
			size := proto.Size(plan)
			if enabled == "false" {
				legacySize = size
			} else {
				require.Less(t, size, legacySize, "exercise real five-pass simplification, not silent retention")
			}
			require.True(t, planparserv2.PlanContainsMembershipFilter(plan))
			// Include the main expression, scorer blobs, query info and output fields;
			// a second copy represents the shared budget across hybrid sub-plans.
			for _, copies := range []int{1, 2} {
				for _, headroom := range []int{1, 0, -1} {
					require.NoError(t, params.Save(params.ProxyCfg.MaxMembershipFilterPlanSize.Key, strconv.Itoa(copies*size+headroom)))
					var accumulated int64
					for i := 0; i < copies; i++ {
						serialized, next, err := MarshalPlanWithMembershipFilterSizeLimit(plan, accumulated)
						if headroom < 0 && i == copies-1 {
							require.ErrorIs(t, err, merr.ErrParameterTooLarge)
							require.Equal(t, merr.InputError, merr.GetErrorType(err))
							require.Equal(t, int32(1102), merr.Status(err).GetCode())
							require.False(t, merr.Status(err).GetRetriable())
							require.Nil(t, serialized)
							require.Equal(t, accumulated, next)
						} else {
							require.NoError(t, err)
							require.Len(t, serialized, size)
							decoded := &planpb.PlanNode{}
							require.NoError(t, proto.Unmarshal(serialized, decoded))
							require.True(t, proto.Equal(plan, decoded))
							require.Equal(t, accumulated+int64(size), next)
						}
						accumulated = next
					}
				}
			}
		})
	}
}
