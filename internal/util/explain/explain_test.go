// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package explain

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
)

func TestMergeAlignsOperatorsByKindAndOrdinalAcrossHeterogeneousShards(t *testing.T) {
	// Shard A runs pre-filter: filter -> mvcc -> vector_search -> project(0) -> project(1)
	shardA := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       2,
			SealedSegments: 2,
			RowsTotal:      1000,
			Operators: []*explainpb.ExplainOpStats{
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
					Segments: 2,
					RowsIn:   1000,
					RowsOut:  80,
					Conditions: []*explainpb.ExplainConditionStats{{
						ExprId:   1,
						FieldId:  101,
						Segments: 2,
						RowsIn:   1000,
						IdxScan:  1000,
						RowsOut:  80,
						Used: []*explainpb.ExplainIndexUseStats{{
							IndexId:  501,
							Family:   "sort",
							Segments: 2,
							IdxScan:  1000,
						}},
					}},
				},
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_MVCC,
					Segments: 2,
					RowsIn:   80,
					RowsOut:  80,
				},
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
					Segments: 2,
					RowsIn:   80,
					RowsOut:  20,
				},
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_PROJECT,
					Ordinal:  1,
					Segments: 2,
					RowsIn:   20,
					RowsOut:  20,
				},
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_PROJECT,
					Ordinal:  0,
					Segments: 2,
					RowsIn:   20,
					RowsOut:  20,
				},
			},
		},
	}

	// Shard B runs post-filter on 1 growing segment: mvcc -> vector_search -> iterative_filter -> project(0)
	shardB := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:        1,
			GrowingSegments: 1,
			RowsTotal:       500,
			Operators: []*explainpb.ExplainOpStats{
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_MVCC,
					Segments: 1,
					RowsIn:   500,
					RowsOut:  490,
				},
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
					Segments: 1,
					RowsIn:   490,
					RowsOut:  50,
				},
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_ITERATIVE_FILTER,
					Segments: 1,
					RowsIn:   50,
					RowsOut:  10,
					Conditions: []*explainpb.ExplainConditionStats{{
						ExprId:          1,
						FieldId:         101,
						Segments:        1,
						RawScanSegments: 1,
						RowsIn:          50,
						RawScan:         50,
						RowsOut:         10,
						Reasons: []*explainpb.ExplainDeclineStats{{
							Reason:   "growing",
							Segments: 1,
							RawScan:  50,
						}},
					}},
				},
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_PROJECT,
					Ordinal:  0,
					Segments: 1,
					RowsIn:   10,
					RowsOut:  10,
				},
			},
		},
	}

	merged := Merge(shardA, nil, shardB)
	require.NotNil(t, merged)
	g := merged.GetGroup()
	assert.Equal(t, int64(3), g.GetSegments())
	assert.Equal(t, int64(2), g.GetSealedSegments())
	assert.Equal(t, int64(1), g.GetGrowingSegments())
	assert.Equal(t, int64(1500), g.GetRowsTotal())

	require.Len(t, g.GetOperators(), 6)
	assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_FILTER, g.GetOperators()[0].GetKind())
	assert.Equal(t, int64(2), g.GetOperators()[0].GetSegments())
	assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_MVCC, g.GetOperators()[1].GetKind())
	assert.Equal(t, int64(3), g.GetOperators()[1].GetSegments())
	assert.Equal(t, int64(580), g.GetOperators()[1].GetRowsIn())
	assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH, g.GetOperators()[2].GetKind())
	assert.Equal(t, int64(3), g.GetOperators()[2].GetSegments())
	assert.Equal(t, int64(570), g.GetOperators()[2].GetRowsIn())
	assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_ITERATIVE_FILTER, g.GetOperators()[3].GetKind())
	assert.Equal(t, int64(1), g.GetOperators()[3].GetSegments())
	assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_PROJECT, g.GetOperators()[4].GetKind())
	assert.Equal(t, int32(0), g.GetOperators()[4].GetOrdinal())
	assert.Equal(t, int64(3), g.GetOperators()[4].GetSegments())
	assert.Equal(t, int64(30), g.GetOperators()[4].GetRowsIn())
	assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_PROJECT, g.GetOperators()[5].GetKind())
	assert.Equal(t, int32(1), g.GetOperators()[5].GetOrdinal())
	assert.Equal(t, int64(2), g.GetOperators()[5].GetSegments())

	assert.Equal(t, []int64{501}, CollectIndexIDs(merged))
}

func TestWrapSubSearchAndAssembleHybridDeduplicatesCommutativelyAndStripsStats(t *testing.T) {
	w1 := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       2,
			SealedSegments: 2,
			RowsTotal:      200,
			SegmentStats: []*explainpb.ExplainSegmentStats{
				{SegmentId: 1, RowsTotal: 120, IsGrowing: false},
				{SegmentId: 2, RowsTotal: 80, IsGrowing: false},
			},
		},
	}
	w2Sub0 := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       1,
			SealedSegments: 1,
			RowsTotal:      95,
			SegmentStats: []*explainpb.ExplainSegmentStats{
				{SegmentId: 10, RowsTotal: 95, IsGrowing: false},
			},
		},
	}
	w2Sub1 := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:        2,
			SealedSegments:  1,
			GrowingSegments: 1,
			RowsTotal:       150,
			SegmentStats: []*explainpb.ExplainSegmentStats{
				{SegmentId: 10, RowsTotal: 100, IsGrowing: false},
				{SegmentId: 11, RowsTotal: 50, IsGrowing: true},
			},
		},
	}

	sub0 := WrapSubSearch(0, []*explainpb.ExecutionExplain{w1, w2Sub0})
	sub1 := WrapSubSearch(1, []*explainpb.ExecutionExplain{w1, w2Sub1})

	assembledAB := AssembleHybrid(sub0, sub1)
	assembledBA := AssembleHybrid(sub1, sub0)
	require.NotNil(t, assembledAB)
	require.True(t, proto.Equal(assembledAB, assembledBA), "AssembleHybrid must be commutative")

	// Union: seg1(120) + seg2(80) + seg10(max=100) + seg11(50 growing) = 4 segs (3 sealed, 1 growing, 350 rows)
	assert.Equal(t, int64(4), assembledAB.GetGroup().GetSegments())
	assert.Equal(t, int64(3), assembledAB.GetGroup().GetSealedSegments())
	assert.Equal(t, int64(1), assembledAB.GetGroup().GetGrowingSegments())
	assert.Equal(t, int64(350), assembledAB.GetGroup().GetRowsTotal())
	assert.Empty(t, assembledAB.GetGroup().GetSegmentStats())
	for _, sub := range assembledAB.GetSubSearches() {
		assert.Empty(t, sub.GetGroup().GetSegmentStats())
	}
}

func TestTwoStageStage1FilterMergeAndTopologicalOrder(t *testing.T) {
	stage1Cold := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Operators: []*explainpb.ExplainOpStats{{
				Kind:     explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER,
				Segments: 2,
				RowsIn:   1000,
				RowsOut:  80,
				Conditions: []*explainpb.ExplainConditionStats{{
					ExprId:   1,
					FieldId:  101,
					Segments: 2,
					RowsIn:   1000,
					IdxScan:  1000,
					RowsOut:  80,
					Used: []*explainpb.ExplainIndexUseStats{{
						IndexId:  5001,
						Family:   "sort",
						Segments: 2,
						IdxScan:  1000,
					}},
				}},
			}},
		},
	}

	t.Run("pre-filter Stage 2 with intra-query sealed cache + cold growing segment", func(t *testing.T) {
		stage2Sealed := &explainpb.ExecutionExplain{
			Group: &explainpb.ExplainSegmentGroup{
				Segments:       2,
				SealedSegments: 2,
				RowsTotal:      1000,
				Operators: []*explainpb.ExplainOpStats{
					{
						Kind:           explainpb.ExplainOp_EXPLAIN_OP_FILTER,
						Segments:       2,
						CachedSegments: 2,
						RowsIn:         1000,
						RowsOut:        80,
					},
					{
						Kind:     explainpb.ExplainOp_EXPLAIN_OP_MVCC,
						Segments: 2,
						RowsIn:   80,
						RowsOut:  80,
					},
					{
						Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
						Segments: 2,
						RowsIn:   80,
						RowsOut:  8,
					},
				},
			},
		}
		growingStage2 := &explainpb.ExecutionExplain{
			Group: &explainpb.ExplainSegmentGroup{
				Segments:        1,
				GrowingSegments: 1,
				RowsTotal:       200,
				Operators: []*explainpb.ExplainOpStats{
					{
						Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
						Segments: 1,
						RowsIn:   200,
						RowsOut:  15,
						Conditions: []*explainpb.ExplainConditionStats{{
							ExprId:          1,
							FieldId:         101,
							Segments:        1,
							RawScanSegments: 1,
							RowsIn:          200,
							RawScan:         200,
							RowsOut:         15,
							Reasons: []*explainpb.ExplainDeclineStats{{
								Reason:   "growing",
								Segments: 1,
								RawScan:  200,
							}},
						}},
					},
					{
						Kind:     explainpb.ExplainOp_EXPLAIN_OP_MVCC,
						Segments: 1,
						RowsIn:   15,
						RowsOut:  15,
					},
					{
						Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
						Segments: 1,
						RowsIn:   15,
						RowsOut:  2,
					},
				},
			},
		}

		merged := Merge(stage1Cold, stage2Sealed, growingStage2)
		assert.Equal(t, int64(3), merged.GetGroup().GetSegments())
		assert.Equal(t, int64(2), merged.GetGroup().GetSealedSegments())
		assert.Equal(t, int64(1), merged.GetGroup().GetGrowingSegments())
		assert.Equal(t, int64(1200), merged.GetGroup().GetRowsTotal())

		ops := merged.GetGroup().GetOperators()
		require.Len(t, ops, 4)
		assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER, ops[0].GetKind())
		assert.Equal(t, int64(2), ops[0].GetSegments())
		require.Len(t, ops[0].GetConditions(), 1)
		assert.Equal(t, int64(1000), ops[0].GetConditions()[0].GetIdxScan())

		assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_FILTER, ops[1].GetKind())
		assert.Equal(t, int64(3), ops[1].GetSegments())
		assert.Equal(t, int64(2), ops[1].GetCachedSegments())
		assert.Equal(t, int64(1200), ops[1].GetRowsIn())
		assert.Equal(t, int64(95), ops[1].GetRowsOut())
	})

	t.Run("post-filter Stage 2 switched to iterative_filter orders stage1_filter ahead of mvcc", func(t *testing.T) {
		stage2Iter := &explainpb.ExecutionExplain{
			Group: &explainpb.ExplainSegmentGroup{
				Segments:       2,
				SealedSegments: 2,
				RowsTotal:      1000,
				Operators: []*explainpb.ExplainOpStats{
					{
						Kind:     explainpb.ExplainOp_EXPLAIN_OP_MVCC,
						Segments: 2,
						RowsIn:   1000,
						RowsOut:  1000,
					},
					{
						Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
						Segments: 2,
						RowsIn:   1000,
						RowsOut:  40,
					},
					{
						Kind:     explainpb.ExplainOp_EXPLAIN_OP_ITERATIVE_FILTER,
						Segments: 2,
						RowsIn:   40,
						RowsOut:  10,
					},
				},
			},
		}

		merged := Merge(stage2Iter, stage1Cold)
		assert.Equal(t, int64(2), merged.GetGroup().GetSegments())
		assert.Equal(t, int64(1000), merged.GetGroup().GetRowsTotal())
		ops := merged.GetGroup().GetOperators()
		require.Len(t, ops, 4)
		assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER, ops[0].GetKind())
		assert.Equal(t, "stage1_filter", OpName(ops[0].GetKind()))
		assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_MVCC, ops[1].GetKind())
		assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH, ops[2].GetKind())
		assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_ITERATIVE_FILTER, ops[3].GetKind())
	})

	t.Run("stage1_filter + cached empty stage2 filter does not duplicate zero-segment AST tree", func(t *testing.T) {
		leaves := map[int64]LeafInfo{
			1: {Condition: "a == 1", Type: "equal", FieldID: 101, Field: "a"},
		}
		asts := map[int]PlanAST{
			-1: {DocAST: &ExprAST{ExprID: 1}},
		}
		stage2Cached := &explainpb.ExecutionExplain{
			Group: &explainpb.ExplainSegmentGroup{
				Segments:       2,
				SealedSegments: 2,
				RowsTotal:      1000,
				Operators: []*explainpb.ExplainOpStats{{
					Kind:           explainpb.ExplainOp_EXPLAIN_OP_FILTER,
					Segments:       2,
					CachedSegments: 2,
					RowsIn:         1000,
					RowsOut:        80,
				}},
			},
		}
		summary := Summarize([]*explainpb.ExecutionExplain{Merge(stage1Cold, stage2Cached)}, leaves, nil, asts, nil, nil)
		require.Len(t, summary.Operators, 2)
		assert.Equal(t, "stage1_filter", summary.Operators[0].Operator)
		require.Len(t, summary.Operators[0].Conditions, 1)
		assert.Equal(t, "filter", summary.Operators[1].Operator)
		assert.Equal(t, 2, summary.Operators[1].CachedSegments)
		assert.Empty(t, summary.Operators[1].Conditions)
	})
}

func TestMergeEmptyZeroAllocAndManySegmentsLinearScaling(t *testing.T) {
	assert.Nil(t, Merge())
	assert.Nil(t, Merge(nil, nil))
	allocs := testing.AllocsPerRun(100, func() {
		_ = Merge()
		_ = Merge(nil, nil)
	})
	assert.Zero(t, allocs)

	const numSegments = 10000
	const numLeaves = 10
	inputs := make([]*explainpb.ExecutionExplain, numSegments)
	for s := 0; s < numSegments; s++ {
		conds := make([]*explainpb.ExplainConditionStats, numLeaves)
		for l := 0; l < numLeaves; l++ {
			conds[l] = &explainpb.ExplainConditionStats{
				ExprId:   int64(numLeaves - l),
				FieldId:  int64(100 + l),
				Segments: 1,
				RowsIn:   100,
				RowsOut:  10,
				IdxScan:  100,
				Used: []*explainpb.ExplainIndexUseStats{{
					IndexId:      int64(500 + l),
					Family:       "inverted",
					Segments:     1,
					IdxScan:      100,
					RowsSegments: 1,
					RowsIn:       100,
					RowsOut:      10,
				}},
			}
		}
		inputs[s] = &explainpb.ExecutionExplain{
			Group: &explainpb.ExplainSegmentGroup{
				Segments:       1,
				SealedSegments: 1,
				RowsTotal:      100,
				SegmentStats: []*explainpb.ExplainSegmentStats{{
					SegmentId: int64(numSegments - s),
					RowsTotal: 100,
				}},
				Operators: []*explainpb.ExplainOpStats{{
					Kind:       explainpb.ExplainOp_EXPLAIN_OP_FILTER,
					Segments:   1,
					RowsIn:     100,
					RowsOut:    10,
					Conditions: conds,
				}},
			},
		}
	}

	merged := Merge(inputs...)
	require.NotNil(t, merged)
	g := merged.GetGroup()
	require.NotNil(t, g)
	assert.Equal(t, int64(numSegments), g.GetSegments())
	require.Len(t, g.GetSegmentStats(), numSegments)
	assert.Equal(t, int64(1), g.GetSegmentStats()[0].GetSegmentId())
	assert.Equal(t, int64(numSegments), g.GetSegmentStats()[numSegments-1].GetSegmentId())
	require.Len(t, g.GetOperators(), 1)
	require.Len(t, g.GetOperators()[0].GetConditions(), numLeaves)
	assert.Equal(t, int64(1), g.GetOperators()[0].GetConditions()[0].GetExprId())
	assert.Equal(t, int64(numSegments), g.GetOperators()[0].GetConditions()[0].GetSegments())
}

func TestMergeHintsAndTwoStageDeduplication(t *testing.T) {
	stage1Sealed := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Hints: []*explainpb.ExplainHintStats{
				{
					IndexId:      200,
					UsedSegments: 1,
					Unused: []*explainpb.ExplainHintReasonStats{
						{Reason: "not_loaded", Segments: 1},
					},
				},
				{
					IndexId:      100,
					UsedSegments: 0,
					Unused: []*explainpb.ExplainHintReasonStats{
						{Reason: "superseded", Segments: 1},
						{Reason: "unsupported_literal", Segments: 1},
					},
				},
			},
			Operators: []*explainpb.ExplainOpStats{{
				Kind:     explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER,
				Segments: 2,
				RowsIn:   200,
				RowsOut:  20,
			}},
		},
	}
	stage2SealedCached := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       2,
			SealedSegments: 2,
			RowsTotal:      200,
			Hints: []*explainpb.ExplainHintStats{
				{
					IndexId:      200,
					UsedSegments: 0,
					Unused: []*explainpb.ExplainHintReasonStats{
						{Reason: "cached", Segments: 2},
					},
				},
				{
					IndexId:      100,
					UsedSegments: 0,
					Unused: []*explainpb.ExplainHintReasonStats{
						{Reason: "cached", Segments: 2},
					},
				},
			},
			Operators: []*explainpb.ExplainOpStats{
				{
					Kind:           explainpb.ExplainOp_EXPLAIN_OP_FILTER,
					Segments:       2,
					CachedSegments: 2,
					RowsIn:         200,
					RowsOut:        20,
				},
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
					Segments: 2,
					RowsIn:   20,
					RowsOut:  10,
				},
			},
		},
	}
	growingWorker := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:        1,
			GrowingSegments: 1,
			RowsTotal:       50,
			Hints: []*explainpb.ExplainHintStats{
				{
					IndexId: 200,
					Unused:  []*explainpb.ExplainHintReasonStats{{Reason: "growing", Segments: 1}},
				},
				{
					IndexId: 100,
					Unused:  []*explainpb.ExplainHintReasonStats{{Reason: "growing", Segments: 1}},
				},
			},
		},
	}

	pairedSealed := MergeTwoStage(stage1Sealed, stage2SealedCached)
	full := Merge(pairedSealed, growingWorker)
	fullReverse := Merge(growingWorker, pairedSealed)
	assert.True(t, proto.Equal(full, fullReverse))

	assert.Equal(t, []int64{100, 200}, CollectIndexIDs(full))
	require.Len(t, full.GetGroup().GetHints(), 2)

	h100 := full.GetGroup().GetHints()[0]
	assert.Equal(t, int64(100), h100.GetIndexId())
	assert.Equal(t, int64(0), h100.GetUsedSegments())
	require.Len(t, h100.GetUnused(), 3)
	assert.Equal(t, "growing", h100.GetUnused()[0].GetReason())
	assert.Equal(t, int64(1), h100.GetUnused()[0].GetSegments())
	assert.Equal(t, "superseded", h100.GetUnused()[1].GetReason())
	assert.Equal(t, int64(1), h100.GetUnused()[1].GetSegments())
	assert.Equal(t, "unsupported_literal", h100.GetUnused()[2].GetReason())
	assert.Equal(t, int64(1), h100.GetUnused()[2].GetSegments())

	h200 := full.GetGroup().GetHints()[1]
	assert.Equal(t, int64(200), h200.GetIndexId())
	assert.Equal(t, int64(1), h200.GetUsedSegments())
	require.Len(t, h200.GetUnused(), 2)
	assert.Equal(t, "growing", h200.GetUnused()[0].GetReason())
	assert.Equal(t, int64(1), h200.GetUnused()[0].GetSegments())
	assert.Equal(t, "not_loaded", h200.GetUnused()[1].GetReason())
	assert.Equal(t, int64(1), h200.GetUnused()[1].GetSegments())
}
