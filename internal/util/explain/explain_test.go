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
	"google.golang.org/protobuf/encoding/protowire"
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
		summary := Summarize([]*explainpb.ExecutionExplain{Merge(stage1Cold, stage2Cached)}, SummarizeOptions{
			Leaves: leaves,
			ASTs:   asts,
		})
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

func TestTwoStageExplainTimingAndPrefetchWait(t *testing.T) {
	stage1 := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Operators: []*explainpb.ExplainOpStats{{
				Kind:             explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER,
				Segments:         2,
				RowsIn:           1000,
				RowsOut:          80,
				Time:             &explainpb.ExplainTimeAccum{Count: 2, SumNs: 3_000_000, MinNs: 1_000_000, MaxNs: 2_000_000},
				PrefetchWaitTime: &explainpb.ExplainTimeAccum{Count: 2, SumNs: 1_200_000, MinNs: 400_000, MaxNs: 800_000},
				Conditions: []*explainpb.ExplainConditionStats{{
					ExprId:       1,
					FieldId:      101,
					Segments:     2,
					RowsIn:       1000,
					IdxScan:      1000,
					RowsOut:      80,
					EvalTime:     &explainpb.ExplainTimeAccum{Count: 2, SumNs: 1_600_000, MinNs: 600_000, MaxNs: 1_000_000},
					PrefetchTime: &explainpb.ExplainTimeAccum{Count: 2, SumNs: 5_000_000, MinNs: 2_000_000, MaxNs: 3_000_000},
					Used: []*explainpb.ExplainIndexUseStats{{
						IndexId:      5001,
						Family:       "sort",
						Segments:     2,
						IdxScan:      1000,
						EvalTime:     &explainpb.ExplainTimeAccum{Count: 2, SumNs: 1_600_000, MinNs: 600_000, MaxNs: 1_000_000},
						PrefetchTime: &explainpb.ExplainTimeAccum{Count: 2, SumNs: 5_000_000, MinNs: 2_000_000, MaxNs: 3_000_000},
					}},
				}},
			}},
		},
	}

	// Stage 2 ran pre-filter on 2 sealed segments (reused Stage 1 whole-filter cache)
	// plus 1 cold growing segment merged associatively alongside stage1_filter.
	stage2SealedPre := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       2,
			SealedSegments: 2,
			RowsTotal:      1000,
			Operators: []*explainpb.ExplainOpStats{
				{
					Kind:             explainpb.ExplainOp_EXPLAIN_OP_FILTER,
					Segments:         2,
					CachedSegments:   2,
					RowsIn:           1000,
					RowsOut:          80,
					Time:             &explainpb.ExplainTimeAccum{Count: 2, SumNs: 22_000, MinNs: 10_000, MaxNs: 12_000},
					PrefetchWaitTime: &explainpb.ExplainTimeAccum{Count: 2, SumNs: 0, MinNs: 0, MaxNs: 0},
				},
				{
					Kind:             explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
					Segments:         2,
					RowsIn:           80,
					RowsOut:          10,
					Time:             &explainpb.ExplainTimeAccum{Count: 2, SumNs: 3_000_000, MinNs: 1_200_000, MaxNs: 1_800_000},
					PrefetchWaitTime: &explainpb.ExplainTimeAccum{Count: 2, SumNs: 300_000, MinNs: 0, MaxNs: 300_000},
				},
			},
		},
	}
	stage2Growing := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:        1,
			GrowingSegments: 1,
			RowsTotal:       500,
			Operators: []*explainpb.ExplainOpStats{
				{
					Kind:             explainpb.ExplainOp_EXPLAIN_OP_FILTER,
					Segments:         1,
					RowsIn:           500,
					RowsOut:          40,
					Time:             &explainpb.ExplainTimeAccum{Count: 1, SumNs: 600_000, MinNs: 600_000, MaxNs: 600_000},
					PrefetchWaitTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 0, MinNs: 0, MaxNs: 0},
					Conditions: []*explainpb.ExplainConditionStats{{
						ExprId:          1,
						FieldId:         101,
						Segments:        1,
						RawScanSegments: 1,
						RowsIn:          500,
						RawScan:         500,
						RowsOut:         40,
						EvalTime:        &explainpb.ExplainTimeAccum{Count: 1, SumNs: 500_000, MinNs: 500_000, MaxNs: 500_000},
						PrefetchTime:    &explainpb.ExplainTimeAccum{Count: 1, SumNs: 0, MinNs: 0, MaxNs: 0},
						Reasons: []*explainpb.ExplainDeclineStats{{
							Reason:       "growing",
							Segments:     1,
							RawScan:      500,
							EvalTime:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 500_000, MinNs: 500_000, MaxNs: 500_000},
							PrefetchTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 0, MinNs: 0, MaxNs: 0},
						}},
					}},
				},
				{
					Kind:             explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
					Segments:         1,
					RowsIn:           40,
					RowsOut:          10,
					Time:             &explainpb.ExplainTimeAccum{Count: 1, SumNs: 1_500_000, MinNs: 1_500_000, MaxNs: 1_500_000},
					PrefetchWaitTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 0, MinNs: 0, MaxNs: 0},
				},
			},
		},
	}

	merged := Merge(Merge(stage2SealedPre, stage1), stage2Growing)

	summary := Summarize([]*explainpb.ExecutionExplain{merged}, SummarizeOptions{
		Leaves: map[int64]LeafInfo{
			1: {Condition: "price > 10", Type: "range", FieldID: 101, Field: "price"},
		},
	})
	require.Len(t, summary.Operators, 3)
	s1Op := summary.Operators[0]
	assert.Equal(t, "stage1_filter", s1Op.Operator)
	assert.Equal(t, &TimeStats{SumNs: 3_000_000, MinNs: 1_000_000, AvgNs: 1_500_000, MaxNs: 2_000_000}, s1Op.TimeNs)
	assert.Equal(t, &TimeStats{SumNs: 1_200_000, MinNs: 400_000, AvgNs: 600_000, MaxNs: 800_000}, s1Op.PrefetchWaitTimeNs)
	require.Len(t, s1Op.Conditions, 1)
	s1Leaf := s1Op.Conditions[0].(*LeafCondition)
	assert.Equal(t, &TimeStats{SumNs: 1_600_000, MinNs: 600_000, AvgNs: 800_000, MaxNs: 1_000_000}, s1Leaf.EvalTimeNs)
	assert.Equal(t, &TimeStats{SumNs: 5_000_000, MinNs: 2_000_000, AvgNs: 2_500_000, MaxNs: 3_000_000}, s1Leaf.PrefetchTimeNs)

	fOp := summary.Operators[1]
	assert.Equal(t, "filter", fOp.Operator)
	assert.Equal(t, 2, fOp.CachedSegments)
	assert.Equal(t, &TimeStats{SumNs: 622_000, MinNs: 10_000, AvgNs: 207_333, MaxNs: 600_000}, fOp.TimeNs)
	assert.Nil(t, fOp.PrefetchWaitTimeNs)
	require.Len(t, fOp.Conditions, 1)
	assert.Equal(t, &TimeStats{SumNs: 500_000, MinNs: 500_000, AvgNs: 500_000, MaxNs: 500_000}, fOp.Conditions[0].(*LeafCondition).EvalTimeNs)

	// Sub-path accumulator with mismatched count (multi-operand / partial unmeasured cache)
	// is suppressed rather than emitted with a mismatched denominator.
	assert.Nil(t, subPathTimeStats(&explainpb.ExplainTimeAccum{Count: 1, SumNs: 300, MinNs: 10, MaxNs: 250}, 2))

	// Zero-row sealed segments keep Stage 1 and Stage 2 as distinct operators via Merge.
	s1WithZeroRow := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Operators: []*explainpb.ExplainOpStats{
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER,
					Segments: 2,
					RowsIn:   100,
					RowsOut:  20,
					Time:     &explainpb.ExplainTimeAccum{Count: 2, SumNs: 502_000, MinNs: 2_000, MaxNs: 500_000},
					Conditions: []*explainpb.ExplainConditionStats{
						{
							ExprId:   1,
							FieldId:  101,
							Segments: 1,
							RowsIn:   100,
							RowsOut:  20,
							IdxScan:  100,
							EvalTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 480_000, MinNs: 480_000, MaxNs: 480_000},
						},
					},
				},
			},
		},
	}
	s2WithZeroRow := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       2,
			SealedSegments: 2,
			RowsTotal:      100,
			Operators: []*explainpb.ExplainOpStats{
				{
					Kind:           explainpb.ExplainOp_EXPLAIN_OP_FILTER,
					Segments:       2,
					CachedSegments: 1,
					RowsIn:         100,
					RowsOut:        20,
					Time:           &explainpb.ExplainTimeAccum{Count: 2, SumNs: 6_000, MinNs: 1_000, MaxNs: 5_000},
				},
			},
		},
	}
	mergedZeroRow := Merge(s2WithZeroRow, s1WithZeroRow)
	zeroRowSummary := Summarize([]*explainpb.ExecutionExplain{mergedZeroRow}, SummarizeOptions{
		Leaves: map[int64]LeafInfo{
			1: {Condition: "price > 10", Type: "range", FieldID: 101, Field: "price"},
		},
	})
	require.Len(t, zeroRowSummary.Operators, 2)
	assert.Equal(t, "stage1_filter", zeroRowSummary.Operators[0].Operator)
	assert.Equal(t, &TimeStats{SumNs: 502_000, MinNs: 2_000, AvgNs: 251_000, MaxNs: 500_000}, zeroRowSummary.Operators[0].TimeNs)
	assert.Equal(t, "filter", zeroRowSummary.Operators[1].Operator)
	assert.Empty(t, zeroRowSummary.Operators[1].Conditions)
	assert.Equal(t, &TimeStats{SumNs: 6_000, MinNs: 1_000, AvgNs: 3_000, MaxNs: 5_000}, zeroRowSummary.Operators[1].TimeNs)
}

func TestMergeTimeAccumCommutativeAndStripsUnknownFields(t *testing.T) {
	// Commutativity of mergeTimeAccum even on edge/negative inputs.
	a := &explainpb.ExplainTimeAccum{Count: 1, SumNs: -10, MinNs: -10, MaxNs: -10}
	b := &explainpb.ExplainTimeAccum{Count: 1, SumNs: 50, MinNs: 50, MaxNs: 50}
	var ab, ba *explainpb.ExplainTimeAccum
	mergeTimeAccum(&ab, a)
	mergeTimeAccum(&ab, b)
	mergeTimeAccum(&ba, b)
	mergeTimeAccum(&ba, a)
	assert.True(t, proto.Equal(ab, ba))

	// Merge must strip unknown protobuf fields copied from newly-introduced nodes
	// instead of preserving the first worker's unmerged unknown bytes.
	unk := protowire.AppendVarint(protowire.AppendTag(nil, 999, protowire.VarintType), 42)
	cond := &explainpb.ExplainConditionStats{ExprId: 1, FieldId: 101, Segments: 1}
	cond.ProtoReflect().SetUnknown(unk)
	op := &explainpb.ExplainOpStats{
		Kind:       explainpb.ExplainOp_EXPLAIN_OP_FILTER,
		Segments:   1,
		Conditions: []*explainpb.ExplainConditionStats{cond},
	}
	op.ProtoReflect().SetUnknown(unk)
	seg := &explainpb.ExplainSegmentStats{SegmentId: 7, RowsTotal: 10}
	seg.ProtoReflect().SetUnknown(unk)

	merged := Merge(&explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       1,
			SealedSegments: 1,
			RowsTotal:      10,
			SegmentStats:   []*explainpb.ExplainSegmentStats{seg},
			Operators:      []*explainpb.ExplainOpStats{op},
		},
	})
	require.NotNil(t, merged)
	require.Len(t, merged.GetGroup().GetOperators(), 1)
	assert.Empty(t, merged.GetGroup().GetOperators()[0].ProtoReflect().GetUnknown())
	require.Len(t, merged.GetGroup().GetOperators()[0].GetConditions(), 1)
	assert.Empty(t, merged.GetGroup().GetOperators()[0].GetConditions()[0].ProtoReflect().GetUnknown())
	require.Len(t, merged.GetGroup().GetSegmentStats(), 1)
	assert.Empty(t, merged.GetGroup().GetSegmentStats()[0].ProtoReflect().GetUnknown())
}

func TestSegmentStatsDetailMergeHybridAndTwoStage(t *testing.T) {
	withDetail := func(growing bool, segID, rows int64, ops ...*explainpb.ExplainOpStats) *explainpb.ExecutionExplain {
		ex := singleSegmentExplain(growing, rows, ops...)
		ex.Group.SegmentStats = []*explainpb.ExplainSegmentStats{{
			SegmentId: segID,
			RowsTotal: rows,
			IsGrowing: growing,
			Operators: append([]*explainpb.ExplainOpStats(nil), ops...),
		}}
		return ex
	}

	// Single-segment detail snapshots merge associatively and commutatively across workers.
	segA := withDetail(false, 101, 200,
		&explainpb.ExplainOpStats{
			Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
			Segments: 1,
			RowsIn:   10,
			RowsOut:  5,
			Time:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 400_000, MinNs: 400_000, MaxNs: 400_000},
		},
		&explainpb.ExplainOpStats{
			Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
			Segments: 1,
			RowsIn:   200,
			RowsOut:  10,
			Time:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 1_000_000, MinNs: 1_000_000, MaxNs: 1_000_000},
		},
	)
	segB := withDetail(true, 102, 50,
		&explainpb.ExplainOpStats{
			Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
			Segments: 1,
			RowsIn:   50,
			RowsOut:  10,
			Time:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 2_000_000, MinNs: 2_000_000, MaxNs: 2_000_000},
		},
	)

	ab := Merge(segA, segB)
	ba := Merge(segB, segA)
	require.NotNil(t, ab)
	assert.True(t, proto.Equal(ab, ba), "Merge with detail SegmentStats must be commutative")
	require.Len(t, ab.GetGroup().GetSegmentStats(), 2)
	assert.Equal(t, int64(101), ab.GetGroup().GetSegmentStats()[0].GetSegmentId())
	assert.False(t, ab.GetGroup().GetSegmentStats()[0].GetIsGrowing())
	assert.Equal(t, int64(200), ab.GetGroup().GetSegmentStats()[0].GetRowsTotal())
	require.Len(t, ab.GetGroup().GetSegmentStats()[0].GetOperators(), 2)
	assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_FILTER, ab.GetGroup().GetSegmentStats()[0].GetOperators()[0].GetKind())
	assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH, ab.GetGroup().GetSegmentStats()[0].GetOperators()[1].GetKind())
	assert.Equal(t, int64(102), ab.GetGroup().GetSegmentStats()[1].GetSegmentId())
	assert.True(t, ab.GetGroup().GetSegmentStats()[1].GetIsGrowing())

	// Same-segment merge with unsorted/unknown ops and an empty-ops peer remains commutative.
	unsortedSeg := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       1,
			SealedSegments: 1,
			RowsTotal:      100,
			SegmentStats: []*explainpb.ExplainSegmentStats{{
				SegmentId: 909,
				RowsTotal: 100,
				Operators: []*explainpb.ExplainOpStats{
					{Kind: explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH, Segments: 1, RowsIn: 10, RowsOut: 5},
					{Kind: explainpb.ExplainOp_EXPLAIN_OP_UNKNOWN, Segments: 1},
					{Kind: explainpb.ExplainOp_EXPLAIN_OP_FILTER, Segments: 1, RowsIn: 100, RowsOut: 10},
				},
			}},
		},
	}
	emptyOpsSameSeg := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			SegmentStats: []*explainpb.ExplainSegmentStats{{
				SegmentId: 909,
				RowsTotal: 100,
			}},
		},
	}
	commAB := Merge(unsortedSeg, emptyOpsSameSeg)
	commBA := Merge(emptyOpsSameSeg, unsortedSeg)
	assert.True(t, proto.Equal(commAB, commBA), "same-segment merge with empty ops must stay commutative")
	require.Len(t, commAB.GetGroup().GetSegmentStats(), 1)
	require.Len(t, commAB.GetGroup().GetSegmentStats()[0].GetOperators(), 2)
	assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_FILTER, commAB.GetGroup().GetSegmentStats()[0].GetOperators()[0].GetKind())
	assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH, commAB.GetGroup().GetSegmentStats()[0].GetOperators()[1].GetKind())

	// HybridSearch AssembleHybrid computes exact top-level union via unified SegmentStats
	// and retains per-sub-search detail SegmentStats while stripping top-level SegmentStats.
	hSub0 := WrapSubSearch(0, []*explainpb.ExecutionExplain{segA})
	hSub1 := WrapSubSearch(1, []*explainpb.ExecutionExplain{segA, segB})
	hAssembled := AssembleHybrid(hSub0, hSub1)
	require.NotNil(t, hAssembled)
	assert.Equal(t, int64(2), hAssembled.GetGroup().GetSegments())
	assert.Equal(t, int64(1), hAssembled.GetGroup().GetSealedSegments())
	assert.Equal(t, int64(1), hAssembled.GetGroup().GetGrowingSegments())
	assert.Equal(t, int64(250), hAssembled.GetGroup().GetRowsTotal())
	assert.Empty(t, hAssembled.GetGroup().GetSegmentStats())
	assert.Len(t, hAssembled.GetSubSearches()[0].GetGroup().GetSegmentStats(), 1)
	assert.Len(t, hAssembled.GetSubSearches()[1].GetGroup().GetSegmentStats(), 2)

	// Two-Stage Search pairs Stage 1 stage1_filter into matching sealed SegmentStats via Merge.
	s1Seg1 := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Operators: []*explainpb.ExplainOpStats{{
				Kind:     explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER,
				Segments: 1,
				RowsIn:   1000,
				RowsOut:  50,
				Time:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 900_000, MinNs: 900_000, MaxNs: 900_000},
				Conditions: []*explainpb.ExplainConditionStats{{
					ExprId:   1,
					FieldId:  101,
					Segments: 1,
					RowsIn:   1000,
					IdxScan:  1000,
					RowsOut:  50,
					Used: []*explainpb.ExplainIndexUseStats{{
						IndexId:  501,
						Family:   "ngram",
						Segments: 1,
						IdxScan:  1000,
					}},
				}},
			}},
			SegmentStats: []*explainpb.ExplainSegmentStats{{
				SegmentId: 301,
				Operators: []*explainpb.ExplainOpStats{{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER,
					Segments: 1,
					RowsIn:   1000,
					RowsOut:  50,
					Time:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 900_000, MinNs: 900_000, MaxNs: 900_000},
					Conditions: []*explainpb.ExplainConditionStats{{
						ExprId:   1,
						FieldId:  101,
						Segments: 1,
						RowsIn:   1000,
						IdxScan:  1000,
						RowsOut:  50,
						Used: []*explainpb.ExplainIndexUseStats{{
							IndexId:  501,
							Family:   "ngram",
							Segments: 1,
							IdxScan:  1000,
						}},
					}},
				}},
			}},
		},
	}
	s2Seg1 := withDetail(false, 301, 1000,
		&explainpb.ExplainOpStats{
			Kind:           explainpb.ExplainOp_EXPLAIN_OP_FILTER,
			Segments:       1,
			CachedSegments: 1,
			RowsIn:         1000,
			RowsOut:        50,
			Time:           &explainpb.ExplainTimeAccum{Count: 1, SumNs: 5_000, MinNs: 5_000, MaxNs: 5_000},
		},
		&explainpb.ExplainOpStats{
			Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
			Segments: 1,
			RowsIn:   50,
			RowsOut:  10,
			Time:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 300_000, MinNs: 300_000, MaxNs: 300_000},
		},
	)
	paired := Merge(s2Seg1, s1Seg1)
	pairedRev := Merge(s1Seg1, s2Seg1)
	assert.True(t, proto.Equal(paired, pairedRev))
	require.Len(t, paired.GetGroup().GetSegmentStats(), 1)
	d301 := paired.GetGroup().GetSegmentStats()[0]
	assert.Equal(t, int64(301), d301.GetSegmentId())
	assert.Equal(t, int64(1000), d301.GetRowsTotal())
	require.Len(t, d301.GetOperators(), 3)
	assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER, d301.GetOperators()[0].GetKind())
	assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_FILTER, d301.GetOperators()[1].GetKind())
	assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH, d301.GetOperators()[2].GetKind())

	// MergeTwoStage also deduplicates per-segment hints in SegmentStats so
	// Stage 1's real filter hint outcome replaces Stage 2's cached hint hit.
	s1Seg1.Group.Hints = []*explainpb.ExplainHintStats{{IndexId: 501, UsedSegments: 1}}
	s1Seg1.Group.SegmentStats[0].Hints = []*explainpb.ExplainHintStats{{IndexId: 501, UsedSegments: 1}}
	s2Seg1.Group.Hints = []*explainpb.ExplainHintStats{{
		IndexId: 501,
		Unused:  []*explainpb.ExplainHintReasonStats{{Reason: "cached", Segments: 1}},
	}}
	s2Seg1.Group.SegmentStats[0].Hints = []*explainpb.ExplainHintStats{{
		IndexId: 501,
		Unused:  []*explainpb.ExplainHintReasonStats{{Reason: "cached", Segments: 1}},
	}}
	twoStage := MergeTwoStage(s1Seg1, s2Seg1)
	require.Len(t, twoStage.GetGroup().GetHints(), 1)
	assert.Equal(t, int64(1), twoStage.GetGroup().GetHints()[0].GetUsedSegments())
	assert.Empty(t, twoStage.GetGroup().GetHints()[0].GetUnused())
	require.Len(t, twoStage.GetGroup().GetSegmentStats(), 1)
	require.Len(t, twoStage.GetGroup().GetSegmentStats()[0].GetHints(), 1)
	assert.Equal(t, int64(1), twoStage.GetGroup().GetSegmentStats()[0].GetHints()[0].GetUsedSegments())
	assert.Empty(t, twoStage.GetGroup().GetSegmentStats()[0].GetHints()[0].GetUnused())
}
