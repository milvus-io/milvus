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

//go:build test && dynamic

package viewquery

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func mustMarshalPlanNode(t *testing.T, node *planpb.PlanNode) []byte {
	t.Helper()
	b, err := proto.Marshal(node)
	require.NoError(t, err)
	return b
}

func TestIsEligiblePlainANNSegmentIteratorRequest(t *testing.T) {
	plainPlan := mustMarshalPlanNode(t, &planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				FieldId: 101,
				QueryInfo: &planpb.QueryInfo{
					Topk:         10,
					MetricType:   "L2",
					RoundDecimal: -1,
				},
			},
		},
	})
	baseReq := func() *internalpb.SearchRequest {
		return &internalpb.SearchRequest{
			Nq:                 1,
			Topk:               10,
			PlaceholderGroup:   []byte("ph"),
			SerializedExprPlan: plainPlan,
		}
	}

	assert.True(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: baseReq()}))
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{
		Request: baseReq(),
		Options: &viewpb.SearchExecutionOptions{FilterOnly: true},
	}))

	multiQuery := baseReq()
	multiQuery.Nq = 2
	assert.True(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: multiQuery}))

	zeroQuery := baseReq()
	zeroQuery.Nq = 0
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: zeroQuery}))

	offsetReq := baseReq()
	offsetReq.Offset = 5
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: offsetReq}))

	groupBy := baseReq()
	groupBy.GroupByFieldId = 102
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: groupBy}))

	groupByPlan := mustMarshalPlanNode(t, &planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				VectorType: planpb.VectorType_FloatVector,
				FieldId:    101,
				QueryInfo: &planpb.QueryInfo{
					Topk:           10,
					MetricType:     "L2",
					RoundDecimal:   -1,
					GroupByFieldId: 102,
					GroupSize:      2,
				},
			},
		},
	})
	groupBy.GroupSize = 2
	groupBy.SerializedExprPlan = groupByPlan
	meta, ok := parseEligibleSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: groupBy})
	assert.True(t, ok)
	assert.True(t, meta.isGroupBy)
	assert.Equal(t, int64(2), meta.groupSize)

	strictSinglePlan := mustMarshalPlanNode(t, &planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				VectorType: planpb.VectorType_FloatVector,
				FieldId:    101,
				QueryInfo: &planpb.QueryInfo{
					Topk:            10,
					MetricType:      "L2",
					RoundDecimal:    -1,
					GroupByFieldId:  102,
					GroupSize:       1,
					StrictGroupSize: true,
				},
			},
		},
	})
	strictSingle := baseReq()
	strictSingle.GroupByFieldId = 102
	strictSingle.GroupSize = 1
	strictSingle.SerializedExprPlan = strictSinglePlan
	meta, ok = parseEligibleSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: strictSingle})
	assert.True(t, ok)
	assert.True(t, meta.isGroupBy)
	assert.Equal(t, int64(1), meta.groupSize)

	strictMultiPlan := mustMarshalPlanNode(t, &planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				VectorType: planpb.VectorType_FloatVector,
				FieldId:    101,
				QueryInfo: &planpb.QueryInfo{
					Topk:            10,
					MetricType:      "L2",
					RoundDecimal:    -1,
					GroupByFieldId:  102,
					GroupSize:       2,
					StrictGroupSize: true,
				},
			},
		},
	})
	strictMulti := baseReq()
	strictMulti.GroupByFieldId = 102
	strictMulti.GroupSize = 2
	strictMulti.SerializedExprPlan = strictMultiPlan
	_, ok = parseEligibleSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: strictMulti})
	assert.False(t, ok)

	iterReq := baseReq()
	iterReq.IsIterator = true
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: iterReq}))

	recallReq := baseReq()
	recallReq.IsRecallEvaluation = true
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: recallReq}))

	scorerReq := baseReq()
	scorerReq.SerializedExprPlan = mustMarshalPlanNode(t, &planpb.PlanNode{
		Scorers: []*planpb.ScoreFunction{{Weight: 1.0}},
	})
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: scorerReq}))

	chainReq := baseReq()
	chainReq.SerializedExprPlan = mustMarshalPlanNode(t, &planpb.PlanNode{
		QuerynodeFunctionChains: []*schemapb.FunctionChain{{}},
	})
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: chainReq}))
}

func TestResolveSegmentIteratorBatchSize(t *testing.T) {
	plain := func(planTopK int64) segmentIteratorPlanMeta {
		return segmentIteratorPlanMeta{planTopK: planTopK, isGroupBy: false, groupSize: 1}
	}
	assert.Equal(t, int64(2400), resolveSegmentIteratorBatchSize(10000, plain(2400), 0))
	assert.Equal(t, int64(2400), resolveSegmentIteratorBatchSize(10000, plain(2400), 100))
	assert.Equal(t, int64(0), resolveSegmentIteratorBatchSize(10000, plain(2400), -1))
	assert.Equal(t, int64(0), resolveSegmentIteratorBatchSize(10000, plain(10000), 0))
	assert.Equal(t, int64(64), resolveSegmentIteratorBatchSize(10000, plain(10000), 64))
	assert.Equal(t, int64(100), resolveSegmentIteratorBatchSize(100, plain(100), 500))

	gb := segmentIteratorPlanMeta{planTopK: 50, isGroupBy: true, groupSize: 3}
	assert.Equal(t, int64(0), resolveSegmentIteratorBatchSize(50, gb, 0))
	assert.Equal(t, int64(0), resolveSegmentIteratorBatchSize(50, gb, -1))
	assert.Equal(t, int64(32), resolveSegmentIteratorBatchSize(50, gb, 32))
	assert.Equal(t, int64(150), resolveSegmentIteratorBatchSize(50, gb, 500))

	rs := segmentIteratorPlanMeta{planTopK: 100, isRangeSearch: true, groupSize: 1}
	assert.Equal(t, int64(0), resolveSegmentIteratorBatchSize(100, rs, 0))
	assert.Equal(t, int64(0), resolveSegmentIteratorBatchSize(100, rs, -1))
	assert.Equal(t, int64(32), resolveSegmentIteratorBatchSize(100, rs, 32))
	assert.Equal(t, int64(100), resolveSegmentIteratorBatchSize(100, rs, 500))

	rangePlan := mustMarshalPlanNode(t, &planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				VectorType: planpb.VectorType_FloatVector,
				FieldId:    101,
				QueryInfo: &planpb.QueryInfo{
					Topk:         10,
					MetricType:   "L2",
					SearchParams: `{"ef": 64, "radius": 1.5}`,
					RoundDecimal: -1,
				},
			},
		},
	})
	rangeReq := &internalpb.SearchRequest{
		Nq:                 1,
		Topk:               10,
		PlaceholderGroup:   []byte("ph"),
		SerializedExprPlan: rangePlan,
	}
	rangeMeta, ok := parseEligibleSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: rangeReq})
	assert.True(t, ok)
	assert.True(t, rangeMeta.isRangeSearch)
	assert.False(t, rangeMeta.isGroupBy)
	assert.False(t, rangeMeta.isIterativeFilter)
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: rangeReq}))

	iterFilter := segmentIteratorPlanMeta{planTopK: 100, isIterativeFilter: true, groupSize: 1}
	assert.Equal(t, int64(0), resolveSegmentIteratorBatchSize(100, iterFilter, 0))
	assert.Equal(t, int64(0), resolveSegmentIteratorBatchSize(100, iterFilter, -1))
	assert.Equal(t, int64(32), resolveSegmentIteratorBatchSize(100, iterFilter, 32))
	assert.Equal(t, int64(100), resolveSegmentIteratorBatchSize(100, iterFilter, 500))

	for _, tc := range []struct {
		name   string
		hints  string
		params string
	}{
		{name: "query_info hints", hints: "iterative_filter", params: `{"ef": 64}`},
		{name: "search_params hints", hints: "", params: `{"ef": 64, "hints": "iterative_filter"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			iterPlan := mustMarshalPlanNode(t, &planpb.PlanNode{
				Node: &planpb.PlanNode_VectorAnns{
					VectorAnns: &planpb.VectorANNS{
						VectorType: planpb.VectorType_FloatVector,
						FieldId:    101,
						Predicates: &planpb.Expr{
							Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}},
						},
						QueryInfo: &planpb.QueryInfo{
							Topk:         10,
							MetricType:   "L2",
							SearchParams: tc.params,
							Hints:        tc.hints,
							RoundDecimal: -1,
						},
					},
				},
			})
			iterReq := &internalpb.SearchRequest{
				Nq:                 1,
				Topk:               10,
				PlaceholderGroup:   []byte("ph"),
				SerializedExprPlan: iterPlan,
			}
			iterMeta, ok := parseEligibleSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: iterReq})
			assert.True(t, ok)
			assert.True(t, iterMeta.isIterativeFilter)
			assert.False(t, iterMeta.isRangeSearch)
			assert.False(t, iterMeta.isGroupBy)
			assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: iterReq}))
		})
	}

	// Hints without predicates falls back to PlainANN (matching PlanProto.cpp).
	noPredIterPlan := mustMarshalPlanNode(t, &planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				VectorType: planpb.VectorType_FloatVector,
				FieldId:    101,
				QueryInfo: &planpb.QueryInfo{
					Topk:         10,
					MetricType:   "L2",
					SearchParams: `{"ef": 64}`,
					Hints:        "iterative_filter",
					RoundDecimal: -1,
				},
			},
		},
	})
	noPredReq := &internalpb.SearchRequest{
		Nq:                 1,
		Topk:               10,
		PlaceholderGroup:   []byte("ph"),
		SerializedExprPlan: noPredIterPlan,
	}
	noPredMeta, ok := parseEligibleSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: noPredReq})
	assert.True(t, ok)
	assert.False(t, noPredMeta.isIterativeFilter)
	assert.True(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: noPredReq}))

	// Element-level predicate is ineligible for segmentIterator.
	elemPlan := mustMarshalPlanNode(t, &planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				VectorType: planpb.VectorType_FloatVector,
				FieldId:    101,
				Predicates: &planpb.Expr{
					Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{}},
				},
				QueryInfo: &planpb.QueryInfo{
					Topk:         10,
					MetricType:   "L2",
					SearchParams: `{"ef": 64}`,
					Hints:        "iterative_filter",
					RoundDecimal: -1,
				},
			},
		},
	})
	elemReq := &internalpb.SearchRequest{
		Nq:                 1,
		Topk:               10,
		PlaceholderGroup:   []byte("ph"),
		SerializedExprPlan: elemPlan,
	}
	_, ok = parseEligibleSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: elemReq})
	assert.False(t, ok)
}

func TestOpenSearchStreamDisabledByDefault(t *testing.T) {
	paramtable.Init()
	cfg := paramtable.Get()
	assert.Equal(t, int64(0), cfg.QueryNodeCfg.SearchSegmentIteratorBatchSize.GetAsInt64())
	assert.Equal(t, 5.0, cfg.QueryNodeCfg.SearchSegmentIteratorScaleFactor.GetAsFloat())
	assert.False(t, cfg.QueryNodeCfg.SearchSegmentIteratorEnablePrefill.GetAsBool())

	handle := &releaseCountingHandle{
		fakeSealedSegmentHandle: fakeSealedSegmentHandle{
			id:      1,
			segment: fakeReadableSegment{id: 1, vchannel: "v1"},
		},
	}
	executor := NewDirectSegmentTaskExecutor(1, nil)
	stream, ok, err := executor.OpenSearchStream(context.Background(), []qnview.QNSearchSegmentTask{
		{
			Handle:  handle,
			Request: &internalpb.SearchRequest{Nq: 1, Topk: 10},
		},
	}, 1024)
	require.NoError(t, err)
	assert.False(t, ok)
	assert.Nil(t, stream)
	assert.Equal(t, 0, handle.releases)
}

func TestResolveSearchStreamParamsWithOverrides(t *testing.T) {
	plainMeta := segmentIteratorPlanMeta{planTopK: 100, groupSize: 1}
	reducedMeta := segmentIteratorPlanMeta{planTopK: 40, groupSize: 1}

	// stream_ann_iter defaults batchSize to 64 when server config is 0 and planTopK is unreduced, and forces scaleFactor = -1.
	bs, sf, prefill := resolveSearchStreamParams(
		reduce.SearchStreamOverrides{Mode: reduce.SearchStreamModeAnnIter},
		100, plainMeta, 0, 5.0, false,
	)
	assert.Equal(t, int64(64), bs)
	assert.Equal(t, -1.0, sf)
	assert.False(t, prefill)

	// Explicit iter_batch_size overrides reduced planTopK and iter_prefill overrides server prefill.
	bs, sf, prefill = resolveSearchStreamParams(
		reduce.SearchStreamOverrides{
			Mode:         reduce.SearchStreamModeAnnIter,
			BatchSize:    24,
			HasBatchSize: true,
			Prefill:      true,
			HasPrefill:   true,
		},
		200, reducedMeta, 0, 5.0, false,
	)
	assert.Equal(t, int64(24), bs)
	assert.Equal(t, -1.0, sf)
	assert.True(t, prefill)

	// stream_progressive restores positive scaleFactor if server configured negative.
	bs, sf, prefill = resolveSearchStreamParams(
		reduce.SearchStreamOverrides{Mode: reduce.SearchStreamModeProgressive},
		100, plainMeta, 0, -1.0, true,
	)
	assert.Equal(t, int64(64), bs)
	assert.Equal(t, 5.0, sf)
	assert.True(t, prefill)

	// Hop-1 stream mode sets BatchSize = -1, disabling segmentIterator even when server config > 0.
	bs, _, _ = resolveSearchStreamParams(
		reduce.SearchStreamOverrides{Mode: reduce.SearchStreamModeStream, BatchSize: -1, HasBatchSize: true},
		100, plainMeta, 32, 5.0, false,
	)
	assert.Equal(t, int64(0), bs)
}
