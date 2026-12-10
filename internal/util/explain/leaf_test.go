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
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
)

func collectLeavesForTest(nodes []ConditionNode) []*LeafCondition {
	var out []*LeafCondition
	for _, n := range nodes {
		switch c := n.(type) {
		case *LogicCondition:
			out = append(out, collectLeavesForTest(c.Children)...)
		case *LeafCondition:
			out = append(out, c)
		}
	}
	return out
}

func singleSegmentExplain(isGrowing bool, rowsTotal int64, ops ...*explainpb.ExplainOpStats) *explainpb.ExecutionExplain {
	var sealed, growing int64 = 1, 0
	if isGrowing {
		sealed, growing = 0, 1
	}
	return &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:        1,
			SealedSegments:  sealed,
			GrowingSegments: growing,
			RowsTotal:       rowsTotal,
			Operators:       ops,
		},
	}
}

func TestSummarizeFlatSegmentBreakdownAndGrowingReason(t *testing.T) {
	leaves := map[int64]LeafInfo{
		1: {Condition: `title contains "%降噪%"`, Type: "contains", FieldID: 101, Field: "title"},
		2: {Condition: "price in (100, 500]", Type: "range", FieldID: 102, Field: "price"},
	}

	seg1 := singleSegmentExplain(false, 50000, &explainpb.ExplainOpStats{
		Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
		Segments: 1,
		RowsIn:   50000,
		RowsOut:  800,
		Conditions: []*explainpb.ExplainConditionStats{
			{
				ExprId:   1,
				FieldId:  101,
				Segments: 1,
				RowsIn:   50000,
				IdxScan:  50000,
				RawScan:  1500,
				RowsOut:  1200,
				Used: []*explainpb.ExplainIndexUseStats{{
					IndexId:      1001,
					Family:       "ngram",
					Segments:     1,
					IdxScan:      50000,
					RawScan:      1500,
					RowsSegments: 1,
					RowsIn:       50000,
					RowsOut:      1200,
				}},
			},
			{
				ExprId:   2,
				FieldId:  102,
				Segments: 1,
				RowsIn:   1200,
				IdxScan:  1200,
				RowsOut:  800,
				Used: []*explainpb.ExplainIndexUseStats{{
					IndexId:      1002,
					Family:       "sort",
					Segments:     1,
					IdxScan:      1200,
					RowsSegments: 1,
					RowsIn:       1200,
					RowsOut:      800,
				}},
			},
		},
	})

	seg2SealedNoIdx := singleSegmentExplain(false, 50000, &explainpb.ExplainOpStats{
		Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
		Segments: 1,
		RowsIn:   50000,
		RowsOut:  900,
		Conditions: []*explainpb.ExplainConditionStats{
			{
				ExprId:          1,
				FieldId:         101,
				Segments:        1,
				RawScanSegments: 1,
				RowsIn:          50000,
				RawScan:         50000,
				RowsOut:         1400,
				Reasons: []*explainpb.ExplainDeclineStats{{
					Reason:       "no_index",
					Segments:     1,
					RawScan:      50000,
					RowsSegments: 1,
					RowsIn:       50000,
					RowsOut:      1400,
				}},
			},
			{
				ExprId:   2,
				FieldId:  102,
				Segments: 1,
				RowsIn:   1400,
				IdxScan:  1400,
				RowsOut:  900,
				Used: []*explainpb.ExplainIndexUseStats{{
					IndexId:      1002,
					Family:       "sort",
					Segments:     1,
					IdxScan:      1400,
					RowsSegments: 1,
					RowsIn:       1400,
					RowsOut:      900,
				}},
			},
		},
	})

	seg3Growing := singleSegmentExplain(true, 50000, &explainpb.ExplainOpStats{
		Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
		Segments: 1,
		RowsIn:   50000,
		RowsOut:  600,
		Conditions: []*explainpb.ExplainConditionStats{
			{
				ExprId:          1,
				FieldId:         101,
				Segments:        1,
				RawScanSegments: 1,
				RowsIn:          50000,
				RawScan:         50000,
				RowsOut:         1000,
				Reasons: []*explainpb.ExplainDeclineStats{{
					Reason:       "growing",
					Segments:     1,
					RawScan:      50000,
					RowsSegments: 1,
					RowsIn:       50000,
					RowsOut:      1000,
				}},
			},
			{
				ExprId:          2,
				FieldId:         102,
				Segments:        1,
				RawScanSegments: 1,
				RowsIn:          1000,
				RawScan:         1000,
				RowsOut:         600,
				Reasons: []*explainpb.ExplainDeclineStats{{
					Reason:       "growing",
					Segments:     1,
					RawScan:      1000,
					RowsSegments: 1,
					RowsIn:       1000,
					RowsOut:      600,
				}},
			},
		},
	})

	summary := Summarize(
		[]*explainpb.ExecutionExplain{seg1, seg2SealedNoIdx, seg3Growing},
		SummarizeOptions{
			Leaves:     leaves,
			IndexNames: map[int64]string{1001: "title_ngram", 1002: "price_sort"},
		},
	)

	assert.Equal(t, 3, summary.Segments)
	assert.Equal(t, 2, summary.SealedSegments)
	assert.Equal(t, 1, summary.GrowingSegments)
	assert.Equal(t, int64(150000), summary.RowsTotal)

	require.Len(t, summary.Operators, 1)
	require.Len(t, summary.Operators[0].Conditions, 2)
	titleCond, ok := summary.Operators[0].Conditions[0].(*LeafCondition)
	require.True(t, ok)
	assert.Equal(t, 2, titleCond.RawScanSegments, "ngram refinement raw_scan is not counted as raw_scan_segments")
	require.Len(t, titleCond.Reasons, 2)
	assert.Equal(t, "growing", titleCond.Reasons[0].Reason)
	assert.Equal(t, "no_index", titleCond.Reasons[1].Reason)
	require.Len(t, titleCond.Used, 1)
	assert.Equal(t, "title_ngram", titleCond.Used[0].IndexName)

	text := RenderText(summary)
	assert.Contains(t, text, "query (segments=3 [sealed=2, growing=1], rows_total=150000)")
	assert.Contains(t, text, "index title_ngram (ngram): segments=1, rows: 50000 -> 1200, idx_scan=50000, raw_scan=1500")
	assert.Contains(t, text, "raw (growing): segments=1, rows: 50000 -> 1000, idx_scan=0, raw_scan=50000")
	assert.Contains(t, text, "raw (no_index): segments=1, rows: 50000 -> 1400, idx_scan=0, raw_scan=50000")
	assert.Contains(t, text, "index price_sort (sort): segments=2, rows: 2600 -> 1700, idx_scan=2600, raw_scan=0")

	rawJSON, err := RenderJSON(summary)
	require.NoError(t, err)
	assert.Contains(t, rawJSON, `"index_name":"price_sort","family":"sort","segments":2,"rows_in":2600,"rows_out":1700,"idx_scan":2600,"raw_scan":0`)
	assert.Contains(t, rawJSON, `"reason":"no_index","segments":1,"rows_in":50000,"rows_out":1400,"idx_scan":0,"raw_scan":50000`)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(rawJSON), &decoded))
	assert.Equal(t, float64(3), decoded["segments"])
	assert.Equal(t, float64(2), decoded["sealed_segments"])
	assert.Equal(t, float64(1), decoded["growing_segments"])
	assert.Equal(t, float64(150000), decoded["rows_total"])
}

func TestRecursiveASTConditionTreeAndRowsInFunnelOrdering(t *testing.T) {
	leaves := map[int64]LeafInfo{
		1: {Condition: "a in (10, +inf)", Type: "range", FieldID: 101, Field: "a"},
		2: {Condition: "b in (20, +inf)", Type: "range", FieldID: 102, Field: "b"},
		3: {Condition: "items[score] in [90, +inf)", Type: "range", FieldID: 103, Field: "items[score]"},
		4: {Condition: "c == 0", Type: "equal", FieldID: 104, Field: "c"},
	}
	// Query AST writes (a OR b) before match_least(items) and skipped leaf c,
	// while runtime evaluates match_least first (rows_in=200) -> (b[100] OR a[70]) -> c(skipped).
	asts := map[int]PlanAST{
		-1: {
			DocAST: &ExprAST{
				Logic: "and",
				Children: []*ExprAST{
					{ExprID: 4},
					{
						Logic: "or",
						Children: []*ExprAST{
							{ExprID: 1},
							{ExprID: 2},
						},
					},
					{
						Logic:    "match_least",
						Field:    "items",
						Count:    2,
						Children: []*ExprAST{{ExprID: 3}},
					},
				},
			},
		},
	}

	seg := singleSegmentExplain(false, 100, &explainpb.ExplainOpStats{
		Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
		Segments: 1,
		RowsIn:   100,
		RowsOut:  12,
		Conditions: []*explainpb.ExplainConditionStats{
			{
				ExprId:   1,
				FieldId:  101,
				Segments: 1,
				RowsIn:   70,
				RowsOut:  20,
			},
			{
				ExprId:   2,
				FieldId:  102,
				Segments: 1,
				RowsIn:   100,
				RowsOut:  30,
			},
			{
				ExprId:      3,
				FieldId:     103,
				Segments:    1,
				RowsIn:      200,
				RowsOut:     12,
				ElementHits: 28,
			},
			{
				ExprId:          4,
				FieldId:         104,
				Segments:        1,
				SkippedSegments: 1,
			},
		},
	})

	summary := Summarize([]*explainpb.ExecutionExplain{seg}, SummarizeOptions{
		Leaves: leaves,
		ASTs:   asts,
	})
	require.Len(t, summary.Operators, 1)
	require.Len(t, summary.Operators[0].Conditions, 3)

	// Top-level AND sorted by rows_in descending with skipped leaf sunk to bottom:
	// [0] match_least(200) -> [1] or(max=100) -> [2] c(skipped)
	first, ok := summary.Operators[0].Conditions[0].(*LogicCondition)
	require.True(t, ok)
	assert.Equal(t, "match_least", first.Logic)
	assert.Equal(t, "items", first.Field)
	require.NotNil(t, first.Count)
	assert.Equal(t, int64(2), *first.Count)

	second, ok := summary.Operators[0].Conditions[1].(*LogicCondition)
	require.True(t, ok)
	assert.Equal(t, "or", second.Logic)
	require.Len(t, second.Children, 2)
	// Inside OR: b(100) ahead of a(70)
	assert.Equal(t, "b in (20, +inf)", second.Children[0].(*LeafCondition).Condition)
	assert.Equal(t, "a in (10, +inf)", second.Children[1].(*LeafCondition).Condition)

	third, ok := summary.Operators[0].Conditions[2].(*LeafCondition)
	require.True(t, ok)
	assert.Equal(t, "c == 0", third.Condition)
	assert.True(t, third.Skipped)
	assert.Equal(t, 1, third.SkippedSegments)

	text := RenderText(summary)
	assert.Contains(t, text, "    match_least (field=items, count=2):\n      expr: items[score] in [90, +inf)")
	assert.Contains(t, text, "    or:\n      expr: b in (20, +inf)")
	assert.Contains(t, text, "    expr: c == 0 (segments=1, skipped_segments=1, skipped=true)")
	assert.Less(t, strings.Index(text, "match_least"), strings.Index(text, "or:\n"))
	assert.Less(t, strings.Index(text, "or:\n"), strings.Index(text, "expr: c == 0"))

	rawJSON, err := RenderJSON(summary)
	require.NoError(t, err)
	assert.NotContains(t, rawJSON, `"logic":"or","condition"`)
	assert.NotContains(t, rawJSON, `"eval_order"`)
}

func TestPartialSkippedNotNullableAndCompareFieldAttribution(t *testing.T) {
	leaves := map[int64]LeafInfo{
		// Two-column CompareExpr intentionally carries FieldID=0, Field=""
		1: {Condition: "a lt b", Type: "compare", FieldID: 0, Field: ""},
		2: {Condition: "v is not null", Type: "null", FieldID: 102, Field: "v"},
	}
	asts := map[int]PlanAST{
		-1: {
			DocAST: &ExprAST{
				Logic:    "and",
				Children: []*ExprAST{{ExprID: 1}, {ExprID: 2}},
			},
		},
	}

	mixed := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       3,
			SealedSegments: 3,
			RowsTotal:      300,
			Operators: []*explainpb.ExplainOpStats{{
				Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
				Segments: 3,
				RowsIn:   300,
				RowsOut:  50,
				Conditions: []*explainpb.ExplainConditionStats{
					{
						ExprId:          1,
						FieldId:         101, // proto carries left column field_id, must NOT overwrite Field=""
						Segments:        3,
						SkippedSegments: 1,
						RawScanSegments: 2,
						RowsIn:          200,
						RawScan:         200,
						RowsOut:         50,
						Reasons: []*explainpb.ExplainDeclineStats{{
							Reason:   "no_index",
							Segments: 2,
							RawScan:  200,
						}},
					},
					{
						ExprId:   2,
						FieldId:  102,
						Segments: 3,
						RowsIn:   300,
						RowsOut:  300,
						Reasons: []*explainpb.ExplainDeclineStats{{
							Reason:       "not_nullable",
							Segments:     3,
							RawScan:      0,
							RowsSegments: 3,
							RowsIn:       300,
							RowsOut:      300,
						}},
					},
				},
			}},
		},
	}

	summary := Summarize(
		[]*explainpb.ExecutionExplain{mixed},
		SummarizeOptions{
			Leaves:     leaves,
			ASTs:       asts,
			FieldNames: map[int64]string{101: "a", 102: "v"},
		},
	)
	all := collectLeavesForTest(summary.Operators[0].Conditions)
	require.Len(t, all, 2)
	// Sorted by rows_in desc: v is not null (300) -> a lt b (200)
	assert.Equal(t, "v is not null", all[0].Condition)
	assert.Equal(t, "a lt b", all[1].Condition)
	assert.Empty(t, all[1].Field, "two-column CompareExpr must not be attributed to a single field")
	assert.Equal(t, 1, all[1].SkippedSegments)
	assert.False(t, all[1].Skipped)

	text := RenderText(summary)
	assert.Contains(t, text, "not_nullable: segments=3, rows: 300 -> 300, idx_scan=0, raw_scan=0")
	assert.NotContains(t, text, "raw (not_nullable)")
	assert.Contains(t, text, "expr: a lt b (segments=3, skipped_segments=1, rows: 200 -> 50, idx_scan=0, raw_scan=200)")

	cfLeaf := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       2,
			SealedSegments: 2,
			RowsTotal:      200,
			Operators: []*explainpb.ExplainOpStats{{
				Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
				Segments: 2,
				RowsIn:   200,
				RowsOut:  0,
				Conditions: []*explainpb.ExplainConditionStats{{
					ExprId:   3,
					FieldId:  103,
					Segments: 2,
					RowsIn:   200,
					RowsOut:  0,
					Reasons: []*explainpb.ExplainDeclineStats{{
						Reason:       "constant_folded",
						Segments:     2,
						RawScan:      0,
						RowsSegments: 2,
						RowsIn:       200,
						RowsOut:      0,
					}},
				}},
			}},
		},
	}
	cfSummary := Summarize(
		[]*explainpb.ExecutionExplain{cfLeaf},
		SummarizeOptions{
			Leaves:     map[int64]LeafInfo{3: {Condition: `meta["big"] in []`, Type: "in", FieldID: 103, Field: "meta"}},
			ASTs:       map[int]PlanAST{-1: {DocAST: &ExprAST{ExprID: 3}}},
			FieldNames: map[int64]string{103: "meta"},
		},
	)
	cfText := RenderText(cfSummary)
	assert.Contains(t, cfText, "constant_folded: segments=2, rows: 200 -> 0, idx_scan=0, raw_scan=0")
	assert.NotContains(t, cfText, "raw (constant_folded)")
}

func TestBareSingleLeafColdAndWholeOperatorCachedTiming(t *testing.T) {
	leaves := map[int64]LeafInfo{
		1: {Condition: "a == 1", Type: "equal", FieldID: 101, Field: "a"},
	}
	asts := map[int]PlanAST{
		-1: {DocAST: &ExprAST{ExprID: 1}},
	}
	mixedTimed := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       3,
			SealedSegments: 3,
			RowsTotal:      300,
			Operators: []*explainpb.ExplainOpStats{{
				Kind:           explainpb.ExplainOp_EXPLAIN_OP_FILTER,
				Segments:       3,
				CachedSegments: 2,
				RowsIn:         300,
				RowsOut:        30,
				Time:           &explainpb.ExplainTimeAccum{Count: 3, SumNs: 520_000, MinNs: 8_000, MaxNs: 500_000},
				Conditions: []*explainpb.ExplainConditionStats{{
					ExprId:       1,
					FieldId:      101,
					Segments:     3,
					RowsIn:       300,
					IdxScan:      100,
					RowsOut:      30,
					EvalTime:     &explainpb.ExplainTimeAccum{Count: 3, SumNs: 500_000, MinNs: 8_000, MaxNs: 480_000},
					PrefetchTime: &explainpb.ExplainTimeAccum{Count: 3, SumNs: 150_000, MinNs: 0, MaxNs: 150_000},
					Used: []*explainpb.ExplainIndexUseStats{{
						IndexId:  501,
						Family:   "sort",
						Segments: 1,
						IdxScan:  100,
						EvalTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 480_000, MinNs: 480_000, MaxNs: 480_000},
					}},
					Reasons: []*explainpb.ExplainDeclineStats{{
						Reason:       "cached",
						Segments:     2,
						EvalTime:     &explainpb.ExplainTimeAccum{Count: 2, SumNs: 20_000, MinNs: 8_000, MaxNs: 12_000},
						PrefetchTime: &explainpb.ExplainTimeAccum{Count: 2, SumNs: 0, MinNs: 0, MaxNs: 0},
					}},
				}},
			}},
		},
	}
	summary := Summarize([]*explainpb.ExecutionExplain{mixedTimed}, SummarizeOptions{
		Leaves: leaves,
		ASTs:   asts,
	})
	require.Len(t, summary.Operators, 1)
	assert.Equal(t, &TimeStats{SumNs: 520_000, MinNs: 8_000, AvgNs: 173_333, MaxNs: 500_000}, summary.Operators[0].TimeNs)
	all := collectLeavesForTest(summary.Operators[0].Conditions)
	require.Len(t, all, 1)
	assert.Equal(t, 3, all[0].Segments)
	assert.Equal(t, &TimeStats{SumNs: 500_000, MinNs: 8_000, AvgNs: 166_666, MaxNs: 480_000}, all[0].EvalTimeNs)
	assert.Equal(t, &TimeStats{SumNs: 150_000, MinNs: 0, AvgNs: 50_000, MaxNs: 150_000}, all[0].PrefetchTimeNs)
	require.Len(t, all[0].Used, 1)
	assert.Equal(t, &TimeStats{SumNs: 480_000, MinNs: 480_000, AvgNs: 480_000, MaxNs: 480_000}, all[0].Used[0].EvalTimeNs)
	require.Len(t, all[0].Reasons, 1)
	assert.Equal(t, &TimeStats{SumNs: 20_000, MinNs: 8_000, AvgNs: 10_000, MaxNs: 12_000}, all[0].Reasons[0].EvalTimeNs)
}

func TestMatchZeroCountAndMultiOperandSubItemRendering(t *testing.T) {
	leaves := map[int64]LeafInfo{
		1: {Condition: "items[score] in (90, +inf)", Type: "range", FieldID: 101, Field: "items[score]"},
		2: {Condition: "a lt b", Type: "compare", FieldID: 0, Field: ""},
	}
	asts := map[int]PlanAST{
		-1: {
			DocAST: &ExprAST{
				Logic: "and",
				Children: []*ExprAST{
					{
						Logic:    "match_most",
						Field:    "items",
						Count:    0,
						HasCount: true,
						Children: []*ExprAST{{ExprID: 1}},
					},
					{ExprID: 2},
				},
			},
		},
	}
	seg := singleSegmentExplain(false, 100, &explainpb.ExplainOpStats{
		Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
		Segments: 1,
		RowsIn:   100,
		RowsOut:  20,
		Conditions: []*explainpb.ExplainConditionStats{
			{
				ExprId:   1,
				FieldId:  101,
				Segments: 1,
				RowsIn:   250,
				RowsOut:  5,
			},
			{
				ExprId:          2,
				FieldId:         102,
				Segments:        1,
				RawScanSegments: 1,
				RowsIn:          100,
				IdxScan:         100,
				RawScan:         100,
				RowsOut:         20,
				Used: []*explainpb.ExplainIndexUseStats{{
					IndexId:  501,
					Family:   "sort",
					Segments: 1,
					IdxScan:  100,
					RawScan:  0,
				}},
				Reasons: []*explainpb.ExplainDeclineStats{{
					Reason:   "no_index",
					Segments: 1,
					RawScan:  100,
				}},
			},
		},
	})
	// Second segment where both operands of `a lt b` fall back to no_index
	// (single path on seg2 with RowsSegments=1, mixed with multi-path seg1 where
	// RowsSegments=0 -> merged RowsSegments=1 < Segments=2, so sub-line rows must
	// be omitted rather than printing contradictory rows: 200 -> 30, raw_scan=300).
	seg2 := singleSegmentExplain(false, 200, &explainpb.ExplainOpStats{
		Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
		Segments: 1,
		RowsIn:   200,
		RowsOut:  30,
		Conditions: []*explainpb.ExplainConditionStats{
			{
				ExprId:          2,
				FieldId:         102,
				Segments:        1,
				RawScanSegments: 1,
				RowsIn:          200,
				RawScan:         200,
				RowsOut:         30,
				Reasons: []*explainpb.ExplainDeclineStats{{
					Reason:       "no_index",
					Segments:     1,
					RawScan:      200,
					RowsSegments: 1,
					RowsIn:       200,
					RowsOut:      30,
				}},
			},
		},
	})

	summary := Summarize(
		[]*explainpb.ExecutionExplain{seg, seg2},
		SummarizeOptions{
			Leaves:     leaves,
			ASTs:       asts,
			IndexNames: map[int64]string{501: "a_sort"},
		},
	)

	text := RenderText(summary)
	assert.Contains(t, text, "match_most (field=items, count=0):")
	assert.Contains(t, text, "index a_sort (sort): segments=1, idx_scan=100, raw_scan=0")
	assert.Contains(t, text, "raw (no_index): segments=2, idx_scan=0, raw_scan=300")

	rawJSON, err := RenderJSON(summary)
	require.NoError(t, err)
	assert.Contains(t, rawJSON, `"logic":"match_most","field":"items","count":0`)
	assert.Contains(t, rawJSON, `"reason":"no_index","segments":2,"idx_scan":0,"raw_scan":300`)
	assert.NotContains(t, rawJSON, `"hints"`)
	assert.NotContains(t, text, "hints:")
}

func TestHintsSummaryAndRendering(t *testing.T) {
	seg := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:        3,
			SealedSegments:  2,
			GrowingSegments: 1,
			RowsTotal:       300,
			Hints: []*explainpb.ExplainHintStats{
				{
					IndexId:      100,
					UsedSegments: 2,
					Unused: []*explainpb.ExplainHintReasonStats{
						{Reason: "growing", Segments: 1},
					},
				},
				{
					IndexId:      200,
					UsedSegments: 0,
					Unused: []*explainpb.ExplainHintReasonStats{
						{Reason: "growing", Segments: 1},
						{Reason: "superseded", Segments: 2},
					},
				},
			},
			Operators: []*explainpb.ExplainOpStats{{
				Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
				Segments: 3,
				RowsIn:   300,
				RowsOut:  10,
			}},
		},
	}

	// Preserve caller priority order [idx_b (200), idx_missing, idx_a (100)] even
	// though proto Hints are sorted by ascending IndexId.
	summary := Summarize([]*explainpb.ExecutionExplain{seg}, SummarizeOptions{
		Hints: []HintSpec{
			{IndexName: "idx_b", IndexID: 200},
			{IndexName: "idx_missing", IgnoredReason: "unknown_index"},
			{IndexName: "idx_a", IndexID: 100},
		},
	})
	text := RenderText(summary)
	assert.Equal(t,
		"query (segments=3 [sealed=2, growing=1], rows_total=300)\n"+
			"  hints:\n"+
			"    idx_b: used_segments=0, unused=[superseded=2, growing=1]\n"+
			"    idx_missing: ignored (unknown_index)\n"+
			"    idx_a: used_segments=2, unused=[growing=1]\n"+
			"  [op 0] vector_search (segments=3, rows: 300 -> 10)\n",
		text)

	rawJSON, err := RenderJSON(summary)
	require.NoError(t, err)
	assert.Contains(t, rawJSON, `"hints":[{"index_name":"idx_b","used_segments":0,"unused":[{"reason":"superseded","segments":2},{"reason":"growing","segments":1}]},{"index_name":"idx_missing","ignored_reason":"unknown_index"},{"index_name":"idx_a","used_segments":2,"unused":[{"reason":"growing","segments":1}]}]`)

	// HybridSearch attaches per-sub-request hints under each sub_search block.
	hybridSub := WrapSubSearch(0, []*explainpb.ExecutionExplain{{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       2,
			SealedSegments: 2,
			RowsTotal:      200,
			SegmentStats: []*explainpb.ExplainSegmentStats{
				{SegmentId: 10, RowsTotal: 100},
				{SegmentId: 11, RowsTotal: 100},
			},
			Hints: []*explainpb.ExplainHintStats{{
				IndexId:      100,
				UsedSegments: 2,
			}},
		},
	}})
	hybridSummary := Summarize([]*explainpb.ExecutionExplain{hybridSub}, SummarizeOptions{
		SubSearches: []SubSearchMeta{
			{
				SubReqIndex: 0,
				AnnsField:   "dense_vec",
				Hints:       []HintSpec{{IndexName: "idx_a", IndexID: 100}},
			},
			{
				SubReqIndex: 1,
				AnnsField:   "sparse_vec",
			},
		},
	})
	hybridText := RenderText(hybridSummary)
	assert.Contains(t, hybridText,
		"  [sub 0] sub_search dense_vec (segments=2 [sealed=2, growing=0], rows_total=200)\n"+
			"    hints:\n"+
			"      idx_a: used_segments=2\n")
	assert.NotContains(t, hybridText, "[sub 1] sub_search sparse_vec (segments=0 [sealed=0, growing=0], rows_total=0)\n    hints:")
}

func TestSummarizeTimingStatsPrefetchWaitAndTextJSONFormatting(t *testing.T) {
	leaves := map[int64]LeafInfo{
		1: {Condition: `title contains "%降噪%"`, Type: "contains", FieldID: 101, Field: "title"},
		2: {Condition: "stock > 0", Type: "range", FieldID: 102, Field: "stock"},
	}

	// Segment 1: evaluated both leaves; filter blocked 79ms waiting on 80ms async prefetch.
	seg1 := singleSegmentExplain(false, 50000,
		&explainpb.ExplainOpStats{
			Kind:             explainpb.ExplainOp_EXPLAIN_OP_FILTER,
			Segments:         1,
			RowsIn:           50000,
			RowsOut:          30,
			Time:             &explainpb.ExplainTimeAccum{Count: 1, SumNs: 81_000_000, MinNs: 81_000_000, MaxNs: 81_000_000},
			PrefetchWaitTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 79_000_000, MinNs: 79_000_000, MaxNs: 79_000_000},
			Conditions: []*explainpb.ExplainConditionStats{
				{
					ExprId:       1,
					FieldId:      101,
					Segments:     1,
					RowsIn:       50000,
					IdxScan:      50000,
					RawScan:      30,
					RowsOut:      30,
					EvalTime:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 1_500_000, MinNs: 1_500_000, MaxNs: 1_500_000},
					PrefetchTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 80_000_000, MinNs: 80_000_000, MaxNs: 80_000_000},
					Used: []*explainpb.ExplainIndexUseStats{{
						IndexId:      501,
						Family:       "ngram",
						Segments:     1,
						IdxScan:      50000,
						RawScan:      30,
						EvalTime:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 1_500_000, MinNs: 1_500_000, MaxNs: 1_500_000},
						PrefetchTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 80_000_000, MinNs: 80_000_000, MaxNs: 80_000_000},
					}},
				},
				{
					ExprId:       2,
					FieldId:      102,
					Segments:     1,
					RowsIn:       30,
					IdxScan:      30,
					RowsOut:      30,
					EvalTime:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 200_000, MinNs: 200_000, MaxNs: 200_000},
					PrefetchTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 0, MinNs: 0, MaxNs: 0},
				},
			},
		},
		&explainpb.ExplainOpStats{
			Kind:             explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
			Segments:         1,
			RowsIn:           30,
			RowsOut:          10,
			Time:             &explainpb.ExplainTimeAccum{Count: 1, SumNs: 4_000_000, MinNs: 4_000_000, MaxNs: 4_000_000},
			PrefetchWaitTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 0, MinNs: 0, MaxNs: 0},
		},
	)

	// Segment 2: leaf 1 returned 0 rows so leaf 2 was short-circuited (skipped_segments=1),
	// though leaf 2's background prefetch still ran for 400us.
	seg2 := singleSegmentExplain(true, 10000,
		&explainpb.ExplainOpStats{
			Kind:             explainpb.ExplainOp_EXPLAIN_OP_FILTER,
			Segments:         1,
			RowsIn:           10000,
			RowsOut:          0,
			Time:             &explainpb.ExplainTimeAccum{Count: 1, SumNs: 1_000_000, MinNs: 1_000_000, MaxNs: 1_000_000},
			PrefetchWaitTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 0, MinNs: 0, MaxNs: 0},
			Conditions: []*explainpb.ExplainConditionStats{
				{
					ExprId:          1,
					FieldId:         101,
					Segments:        1,
					RawScanSegments: 1,
					RowsIn:          10000,
					RawScan:         10000,
					RowsOut:         0,
					EvalTime:        &explainpb.ExplainTimeAccum{Count: 1, SumNs: 900_000, MinNs: 900_000, MaxNs: 900_000},
					PrefetchTime:    &explainpb.ExplainTimeAccum{Count: 1, SumNs: 0, MinNs: 0, MaxNs: 0},
					Reasons: []*explainpb.ExplainDeclineStats{{
						Reason:       "growing",
						Segments:     1,
						RawScan:      10000,
						EvalTime:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 900_000, MinNs: 900_000, MaxNs: 900_000},
						PrefetchTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 0, MinNs: 0, MaxNs: 0},
					}},
				},
				{
					ExprId:          2,
					FieldId:         102,
					Segments:        1,
					SkippedSegments: 1,
					PrefetchTime:    &explainpb.ExplainTimeAccum{Count: 1, SumNs: 400_000, MinNs: 400_000, MaxNs: 400_000},
				},
			},
		},
		&explainpb.ExplainOpStats{
			Kind:             explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
			Segments:         1,
			RowsIn:           0,
			RowsOut:          0,
			Time:             &explainpb.ExplainTimeAccum{Count: 1, SumNs: 100_000, MinNs: 100_000, MaxNs: 100_000},
			PrefetchWaitTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 0, MinNs: 0, MaxNs: 0},
		},
	)

	summary := Summarize(
		[]*explainpb.ExecutionExplain{seg1, seg2},
		SummarizeOptions{
			Leaves:     leaves,
			IndexNames: map[int64]string{501: "title_ngram"},
		},
	)

	require.Len(t, summary.Operators, 2)
	fOp := summary.Operators[0]
	assert.Equal(t, &TimeStats{SumNs: 82_000_000, MinNs: 1_000_000, AvgNs: 41_000_000, MaxNs: 81_000_000}, fOp.TimeNs)
	assert.Equal(t, &TimeStats{SumNs: 79_000_000, MinNs: 0, AvgNs: 39_500_000, MaxNs: 79_000_000}, fOp.PrefetchWaitTimeNs)

	// vector_search had prefetch_wait_time sum=0, so PrefetchWaitTimeNs is omitted (nil).
	vsOp := summary.Operators[1]
	assert.Equal(t, &TimeStats{SumNs: 4_100_000, MinNs: 100_000, AvgNs: 2_050_000, MaxNs: 4_000_000}, vsOp.TimeNs)
	assert.Nil(t, vsOp.PrefetchWaitTimeNs)

	// Leaf 2 has 1 evaluated segment (200us) and 1 skipped segment (prefetch 400us).
	leaf2 := fOp.Conditions[1].(*LeafCondition)
	assert.Equal(t, 1, leaf2.SkippedSegments)
	assert.Equal(t, &TimeStats{SumNs: 200_000, MinNs: 200_000, AvgNs: 200_000, MaxNs: 200_000}, leaf2.EvalTimeNs)
	assert.Equal(t, &TimeStats{SumNs: 400_000, MinNs: 0, AvgNs: 200_000, MaxNs: 400_000}, leaf2.PrefetchTimeNs)

	text := RenderText(summary)
	assert.Contains(t, text, "[op 0] filter (segments=2, rows: 60000 -> 30, time: avg=41ms, max=81ms, min=1ms, sum=82ms, prefetch_wait: avg=39.5ms, max=79ms, min=0ns, sum=79ms)")
	assert.Contains(t, text, "[op 1] vector_search (segments=2, rows: 30 -> 10, time: avg=2.05ms, max=4ms, min=100us, sum=4.1ms)")
	assert.NotContains(t, text, "prefetch_wait_us")
	assert.Contains(t, text, "expr: stock > 0 (segments=2, skipped_segments=1, rows: 30 -> 30, idx_scan=30, raw_scan=0, eval=200us, prefetch: avg=200us, max=400us, min=0ns, sum=400us)")

	rawJSON, err := RenderJSON(summary)
	require.NoError(t, err)
	assert.Contains(t, rawJSON, `"prefetch_wait_time_ns":{"sum_ns":79000000,"min_ns":0,"avg_ns":39500000,"max_ns":79000000}`)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(rawJSON), &decoded))
	ops := decoded["operators"].([]any)
	op0 := ops[0].(map[string]any)
	assert.Equal(t, float64(79_000_000), op0["prefetch_wait_time_ns"].(map[string]any)["sum_ns"])
	cond1 := op0["conditions"].([]any)[1].(map[string]any)
	assert.Equal(t, float64(200_000), cond1["eval_time_ns"].(map[string]any)["sum_ns"])
	assert.Equal(t, float64(400_000), cond1["prefetch_time_ns"].(map[string]any)["sum_ns"])
}

func TestAdaptiveDurationFormattingAndMultiLeafWholeFilterCacheTiming(t *testing.T) {
	cases := []struct {
		ns   int64
		want string
	}{
		{0, "0ns"},
		{-5, "0ns"},
		{1, "1ns"},
		{420, "420ns"},
		{999, "999ns"},
		{1_000, "1us"},
		{12_500, "12.5us"},
		{12_345, "12.35us"},
		{999_994, "999.99us"},
		{999_995, "1ms"},
		{8_100_000, "8.1ms"},
		{999_994_999, "999.99ms"},
		{999_995_000, "1s"},
		{1_250_000_000, "1.25s"},
		{9_223_372_036_849_999_999, "9223372036.85s"},
		{math.MaxInt64, "9223372036.85s"},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, string(appendDurationNs(nil, tc.ns)), "ns=%d", tc.ns)
	}

	// Multi-leaf whole-filter cache hit on sealed segment omits unmeasured leaf eval_time,
	// so condition-level eval_time is suppressed across the mixed 2-segment group while
	// the evaluated growing child still reports its measured eval_time.
	leaves := map[int64]LeafInfo{
		1: {Condition: "a > 10", Type: "range", FieldID: 101, Field: "a"},
	}
	sealedCached := singleSegmentExplain(false, 1000, &explainpb.ExplainOpStats{
		Kind:           explainpb.ExplainOp_EXPLAIN_OP_FILTER,
		Segments:       1,
		CachedSegments: 1,
		RowsIn:         1000,
		RowsOut:        50,
		Time:           &explainpb.ExplainTimeAccum{Count: 1, SumNs: 420, MinNs: 420, MaxNs: 420},
		Conditions: []*explainpb.ExplainConditionStats{{
			ExprId:       1,
			FieldId:      101,
			Segments:     1,
			PrefetchTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 0, MinNs: 0, MaxNs: 0},
			Reasons: []*explainpb.ExplainDeclineStats{{
				Reason:   "cached",
				Segments: 1,
			}},
		}},
	})
	growingEval := singleSegmentExplain(true, 200, &explainpb.ExplainOpStats{
		Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
		Segments: 1,
		RowsIn:   200,
		RowsOut:  10,
		Time:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 15_000, MinNs: 15_000, MaxNs: 15_000},
		Conditions: []*explainpb.ExplainConditionStats{{
			ExprId:          1,
			FieldId:         101,
			Segments:        1,
			RawScanSegments: 1,
			RowsIn:          200,
			RawScan:         200,
			RowsOut:         10,
			EvalTime:        &explainpb.ExplainTimeAccum{Count: 1, SumNs: 12_500, MinNs: 12_500, MaxNs: 12_500},
			PrefetchTime:    &explainpb.ExplainTimeAccum{Count: 1, SumNs: 0, MinNs: 0, MaxNs: 0},
			Reasons: []*explainpb.ExplainDeclineStats{{
				Reason:       "growing",
				Segments:     1,
				RowsSegments: 1,
				RowsIn:       200,
				RowsOut:      10,
				RawScan:      200,
				EvalTime:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 12_500, MinNs: 12_500, MaxNs: 12_500},
				PrefetchTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 0, MinNs: 0, MaxNs: 0},
			}},
		}},
	})
	summary := Summarize([]*explainpb.ExecutionExplain{sealedCached, growingEval}, SummarizeOptions{
		Leaves: leaves,
	})
	require.Len(t, summary.Operators, 1)
	cond := summary.Operators[0].Conditions[0].(*LeafCondition)
	assert.Nil(t, cond.EvalTimeNs)
	require.Len(t, cond.Reasons, 2)
	assert.Equal(t, "cached", cond.Reasons[0].Reason)
	assert.Nil(t, cond.Reasons[0].EvalTimeNs)
	assert.Equal(t, "growing", cond.Reasons[1].Reason)
	assert.Equal(t, &TimeStats{SumNs: 12_500, MinNs: 12_500, AvgNs: 12_500, MaxNs: 12_500}, cond.Reasons[1].EvalTimeNs)

	text := RenderText(summary)
	assert.Contains(t, text, "expr: a > 10 (segments=2, rows: 200 -> 10, idx_scan=0, raw_scan=200)\n")
	assert.Contains(t, text, "cached: segments=1, idx_scan=0, raw_scan=0\n")
	assert.Contains(t, text, "raw (growing): segments=1, rows: 200 -> 10, idx_scan=0, raw_scan=200, eval=12.5us\n")

	// Mixed-version rolling upgrade: 1 legacy segment without timing + 1 new segment
	// with timing must suppress both OpSummary.TimeNs and LeafCondition.EvalTimeNs.
	legacySeg := singleSegmentExplain(false, 500, &explainpb.ExplainOpStats{
		Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
		Segments: 1,
		RowsIn:   500,
		RowsOut:  25,
		Conditions: []*explainpb.ExplainConditionStats{{
			ExprId:          1,
			FieldId:         101,
			Segments:        1,
			RawScanSegments: 1,
			RowsIn:          500,
			RawScan:         500,
			RowsOut:         25,
			Reasons: []*explainpb.ExplainDeclineStats{{
				Reason:       "no_index",
				Segments:     1,
				RowsSegments: 1,
				RowsIn:       500,
				RowsOut:      25,
				RawScan:      500,
			}},
		}},
	})
	mixed := Summarize([]*explainpb.ExecutionExplain{legacySeg, growingEval}, SummarizeOptions{Leaves: leaves})
	require.Len(t, mixed.Operators, 1)
	assert.Nil(t, mixed.Operators[0].TimeNs)
	mixedCond := mixed.Operators[0].Conditions[0].(*LeafCondition)
	assert.Nil(t, mixedCond.EvalTimeNs)

	// RenderText depends strictly on exported Summary fields (JSON round-trip invariant).
	opOnly := Summarize([]*explainpb.ExecutionExplain{
		singleSegmentExplain(false, 100, &explainpb.ExplainOpStats{
			Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
			Segments: 1,
			RowsIn:   100,
			RowsOut:  10,
			Time:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 2_500_000, MinNs: 2_500_000, MaxNs: 2_500_000},
		}),
		singleSegmentExplain(false, 100, &explainpb.ExplainOpStats{
			Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
			Segments: 1,
			RowsIn:   100,
			RowsOut:  10,
			Time:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 4_500_000, MinNs: 4_500_000, MaxNs: 4_500_000},
		}),
	}, SummarizeOptions{})
	rawJSON, err := RenderJSON(opOnly)
	require.NoError(t, err)
	var roundTripped Summary
	require.NoError(t, json.Unmarshal([]byte(rawJSON), &roundTripped))
	assert.Equal(t, RenderText(opOnly), RenderText(&roundTripped))
}

func TestSummarizeDetailModeSortingFinalizationAndHybrid(t *testing.T) {
	leaves := map[int64]LeafInfo{
		1: {Condition: `title contains "%降噪%"`, Type: "contains", FieldID: 101, Field: "title"},
	}

	// Fast sealed segment (total op time = 1.2ms).
	fastSealed := singleSegmentExplain(false, 20000,
		&explainpb.ExplainOpStats{
			Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
			Segments: 1,
			RowsIn:   20000,
			RowsOut:  15,
			Time:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 800_000, MinNs: 800_000, MaxNs: 800_000},
			Conditions: []*explainpb.ExplainConditionStats{{
				ExprId:   1,
				FieldId:  101,
				Segments: 1,
				RowsIn:   20000,
				IdxScan:  20000,
				RowsOut:  15,
				EvalTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 750_000, MinNs: 750_000, MaxNs: 750_000},
				Used: []*explainpb.ExplainIndexUseStats{{
					IndexId:  901,
					Family:   "ngram",
					Segments: 1,
					IdxScan:  20000,
					EvalTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 750_000, MinNs: 750_000, MaxNs: 750_000},
				}},
			}},
		},
		&explainpb.ExplainOpStats{
			Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
			Segments: 1,
			RowsIn:   15,
			RowsOut:  5,
			Time:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 400_000, MinNs: 400_000, MaxNs: 400_000},
		},
	)
	attachDetail := func(ex *explainpb.ExecutionExplain, segID int64, isGrowing bool) {
		g := ex.GetGroup()
		g.SegmentStats = []*explainpb.ExplainSegmentStats{{
			SegmentId: segID,
			RowsTotal: g.GetRowsTotal(),
			IsGrowing: isGrowing,
			Operators: append([]*explainpb.ExplainOpStats(nil), g.GetOperators()...),
		}}
	}
	attachDetail(fastSealed, 449101, false)

	// Slow cold sealed segment (total op time = 85ms).
	slowSealed := singleSegmentExplain(false, 50000,
		&explainpb.ExplainOpStats{
			Kind:             explainpb.ExplainOp_EXPLAIN_OP_FILTER,
			Segments:         1,
			RowsIn:           50000,
			RowsOut:          30,
			Time:             &explainpb.ExplainTimeAccum{Count: 1, SumNs: 81_000_000, MinNs: 81_000_000, MaxNs: 81_000_000},
			PrefetchWaitTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 79_000_000, MinNs: 79_000_000, MaxNs: 79_000_000},
			Conditions: []*explainpb.ExplainConditionStats{{
				ExprId:       1,
				FieldId:      101,
				Segments:     1,
				RowsIn:       50000,
				IdxScan:      50000,
				RawScan:      30,
				RowsOut:      30,
				EvalTime:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 1_500_000, MinNs: 1_500_000, MaxNs: 1_500_000},
				PrefetchTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 80_000_000, MinNs: 80_000_000, MaxNs: 80_000_000},
				Used: []*explainpb.ExplainIndexUseStats{{
					IndexId:      902,
					Family:       "ngram",
					Segments:     1,
					IdxScan:      50000,
					RawScan:      30,
					EvalTime:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 1_500_000, MinNs: 1_500_000, MaxNs: 1_500_000},
					PrefetchTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 80_000_000, MinNs: 80_000_000, MaxNs: 80_000_000},
				}},
			}},
		},
		&explainpb.ExplainOpStats{
			Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
			Segments: 1,
			RowsIn:   30,
			RowsOut:  10,
			Time:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 4_000_000, MinNs: 4_000_000, MaxNs: 4_000_000},
		},
	)
	attachDetail(slowSealed, 449102, false)

	// Growing segment (total op time = 2ms).
	growingSeg := singleSegmentExplain(true, 10000,
		&explainpb.ExplainOpStats{
			Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
			Segments: 1,
			RowsIn:   10000,
			RowsOut:  8,
			Time:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 1_500_000, MinNs: 1_500_000, MaxNs: 1_500_000},
			Conditions: []*explainpb.ExplainConditionStats{{
				ExprId:          1,
				FieldId:         101,
				Segments:        1,
				RawScanSegments: 1,
				RowsIn:          10000,
				RawScan:         10000,
				RowsOut:         8,
				EvalTime:        &explainpb.ExplainTimeAccum{Count: 1, SumNs: 1_500_000, MinNs: 1_500_000, MaxNs: 1_500_000},
				Reasons: []*explainpb.ExplainDeclineStats{{
					Reason:   "growing",
					Segments: 1,
					RawScan:  10000,
					EvalTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 1_500_000, MinNs: 1_500_000, MaxNs: 1_500_000},
				}},
			}},
		},
		&explainpb.ExplainOpStats{
			Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
			Segments: 1,
			RowsIn:   8,
			RowsOut:  4,
			Time:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 500_000, MinNs: 500_000, MaxNs: 500_000},
		},
	)
	attachDetail(growingSeg, 449103, true)

	indexNames := map[int64]string{901: "title_ngram_a", 902: "title_ngram_b"}
	fieldNames := map[int64]string{101: "title"}

	// Default summary mode hides SegmentDetails even if present on proto.
	summaryOnly := Summarize([]*explainpb.ExecutionExplain{fastSealed, slowSealed, growingSeg}, SummarizeOptions{
		Leaves:     leaves,
		IndexNames: indexNames,
		FieldNames: fieldNames,
	})
	assert.Equal(t, LevelSummary, summaryOnly.Level)
	assert.Empty(t, summaryOnly.SegmentDetails)

	// Detail mode emits slowest-first SegmentDetails alongside aggregated Operators.
	assert.ElementsMatch(t, []int64{901, 902}, CollectIndexIDs(fastSealed, slowSealed, growingSeg))
	detail := Summarize([]*explainpb.ExecutionExplain{fastSealed, slowSealed, growingSeg}, SummarizeOptions{
		Detail:     true,
		Leaves:     leaves,
		IndexNames: indexNames,
		FieldNames: fieldNames,
	})
	assert.Equal(t, LevelDetail, detail.Level)
	assert.Len(t, collectLeavesForTest(detail.Operators[0].Conditions), 1)

	require.Len(t, detail.SegmentDetails, 3)
	assert.Equal(t, int64(449102), detail.SegmentDetails[0].SegmentID)
	assert.Equal(t, SegmentStateSealed, detail.SegmentDetails[0].State)
	assert.Equal(t, int64(50000), detail.SegmentDetails[0].RowsTotal)
	assert.Equal(t, "title_ngram_b", detail.SegmentDetails[0].Operators[0].Conditions[0].(*LeafCondition).Used[0].IndexName)

	assert.Equal(t, int64(449103), detail.SegmentDetails[1].SegmentID)
	assert.Equal(t, SegmentStateGrowing, detail.SegmentDetails[1].State)

	assert.Equal(t, int64(449101), detail.SegmentDetails[2].SegmentID)
	assert.Equal(t, SegmentStateSealed, detail.SegmentDetails[2].State)
	assert.Equal(t, "title_ngram_a", detail.SegmentDetails[2].Operators[0].Conditions[0].(*LeafCondition).Used[0].IndexName)

	text := RenderText(detail)
	assert.Contains(t, text, "  segments_detail (count=3):\n")
	assert.Contains(t, text, "    [segment 449102] sealed (rows_total=50000)\n")
	assert.Contains(t, text, "      [op 0] filter (segments=1, rows: 50000 -> 30, time=81ms, prefetch_wait=79ms)\n")
	assert.Contains(t, text, "    [segment 449103] growing (rows_total=10000)\n")
	assert.Less(t, strings.Index(text, "[segment 449102]"), strings.Index(text, "[segment 449103]"))
	assert.Less(t, strings.Index(text, "[segment 449103]"), strings.Index(text, "[segment 449101]"))

	rawJSON, err := RenderJSON(detail)
	require.NoError(t, err)
	assert.Contains(t, rawJSON, `"level":"detail"`)
	assert.Contains(t, rawJSON, `"segments_detail":[`)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(rawJSON), &decoded))
	segDetails := decoded["segments_detail"].([]any)
	require.Len(t, segDetails, 3)
	assert.Equal(t, float64(449102), segDetails[0].(map[string]any)["segment_id"])

	// HybridSearch detail mode computes exact top-level union from unified
	// SegmentStats while rendering slowest-first per-sub-search segments_detail.
	hSub0 := WrapSubSearch(0, []*explainpb.ExecutionExplain{fastSealed, slowSealed})
	hSub1 := WrapSubSearch(1, []*explainpb.ExecutionExplain{growingSeg})
	assert.ElementsMatch(t, []int64{901, 902}, CollectIndexIDs(hSub0, hSub1))
	hybridDetail := Summarize(
		[]*explainpb.ExecutionExplain{hSub0, hSub1},
		SummarizeOptions{
			Detail:      true,
			Leaves:      leaves,
			SubSearches: []SubSearchMeta{{SubReqIndex: 0, AnnsField: "dense_vec"}, {SubReqIndex: 1, AnnsField: "sparse_vec"}},
			IndexNames:  indexNames,
			FieldNames:  fieldNames,
		},
	)
	assert.Equal(t, 3, hybridDetail.Segments)
	assert.Equal(t, 2, hybridDetail.SealedSegments)
	assert.Equal(t, 1, hybridDetail.GrowingSegments)
	assert.Equal(t, int64(80000), hybridDetail.RowsTotal)
	require.Len(t, hybridDetail.SubSearches, 2)
	require.Len(t, hybridDetail.SubSearches[0].SegmentDetails, 2)
	assert.Equal(t, int64(449102), hybridDetail.SubSearches[0].SegmentDetails[0].SegmentID)
	require.Len(t, hybridDetail.SubSearches[1].SegmentDetails, 1)
	assert.Equal(t, SegmentStateGrowing, hybridDetail.SubSearches[1].SegmentDetails[0].State)

	hybridText := RenderText(hybridDetail)
	assert.Contains(t, hybridText, "    segments_detail (count=2):\n")
	assert.Contains(t, hybridText, "      [segment 449102] sealed (rows_total=50000)\n")
	assert.Contains(t, hybridText, "    segments_detail (count=1):\n")
}

func TestSegmentDetailsPerSegmentHints(t *testing.T) {
	segA := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       1,
			SealedSegments: 1,
			RowsTotal:      1000,
			Hints: []*explainpb.ExplainHintStats{
				{IndexId: 100, Unused: []*explainpb.ExplainHintReasonStats{{Reason: "superseded", Segments: 1}}},
				{IndexId: 200, UsedSegments: 1},
			},
			SegmentStats: []*explainpb.ExplainSegmentStats{{
				SegmentId: 501,
				RowsTotal: 1000,
				Hints: []*explainpb.ExplainHintStats{
					{IndexId: 100, Unused: []*explainpb.ExplainHintReasonStats{{Reason: "superseded", Segments: 1}}},
					{IndexId: 200, UsedSegments: 1},
				},
				Operators: []*explainpb.ExplainOpStats{{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
					Segments: 1,
					RowsIn:   1000,
					RowsOut:  10,
				}},
			}},
		},
	}
	segB := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:        1,
			GrowingSegments: 1,
			RowsTotal:       500,
			Hints: []*explainpb.ExplainHintStats{
				{IndexId: 100, Unused: []*explainpb.ExplainHintReasonStats{{Reason: "growing", Segments: 1}}},
				{IndexId: 200, Unused: []*explainpb.ExplainHintReasonStats{{Reason: "growing", Segments: 1}}},
			},
			SegmentStats: []*explainpb.ExplainSegmentStats{{
				SegmentId: 502,
				RowsTotal: 500,
				IsGrowing: true,
				Hints: []*explainpb.ExplainHintStats{
					{IndexId: 100, Unused: []*explainpb.ExplainHintReasonStats{{Reason: "growing", Segments: 1}}},
					{IndexId: 200, Unused: []*explainpb.ExplainHintReasonStats{{Reason: "growing", Segments: 1}}},
				},
				Operators: []*explainpb.ExplainOpStats{{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
					Segments: 1,
					RowsIn:   500,
					RowsOut:  5,
				}},
			}},
		},
	}

	summary := Summarize([]*explainpb.ExecutionExplain{segA, segB}, SummarizeOptions{
		Detail: true,
		Hints: []HintSpec{
			{IndexName: "idx_typo", IgnoredReason: "unknown_index"},
			{IndexName: "idx_ng4", IndexID: 200},
			{IndexName: "idx_ng2", IndexID: 100},
		},
	})
	require.Len(t, summary.Hints, 3)
	require.Len(t, summary.SegmentDetails, 2)

	// Per-segment hints omit Proxy-ignored static hints and preserve caller
	// priority order [idx_ng4 (200), idx_ng2 (100)].
	require.Len(t, summary.SegmentDetails[0].Hints, 2)
	assert.Equal(t, "idx_ng4", summary.SegmentDetails[0].Hints[0].IndexName)
	assert.Equal(t, 1, *summary.SegmentDetails[0].Hints[0].UsedSegments)
	assert.Equal(t, "idx_ng2", summary.SegmentDetails[0].Hints[1].IndexName)
	assert.Equal(t, "superseded", summary.SegmentDetails[0].Hints[1].Unused[0].Reason)

	text := RenderText(summary)
	assert.Contains(t, text,
		"    [segment 501] sealed (rows_total=1000)\n"+
			"      hints:\n"+
			"        idx_ng4: used_segments=1\n"+
			"        idx_ng2: used_segments=0, unused=[superseded=1]\n")
	assert.Contains(t, text,
		"    [segment 502] growing (rows_total=500)\n"+
			"      hints:\n"+
			"        idx_ng4: used_segments=0, unused=[growing=1]\n"+
			"        idx_ng2: used_segments=0, unused=[growing=1]\n")

	// When every hint is statically ignored (e.g. unreferenced), top-level hints
	// report ignored (unreferenced) while per-segment details omit hints cleanly.
	allIgnored := Summarize([]*explainpb.ExecutionExplain{segA, segB}, SummarizeOptions{
		Detail: true,
		Hints: []HintSpec{
			{IndexName: "idx_ng4", IndexID: 200, IgnoredReason: "unreferenced"},
			{IndexName: "idx_ng2", IndexID: 100, IgnoredReason: "unreferenced"},
		},
	})
	require.Len(t, allIgnored.Hints, 2)
	assert.Equal(t, "unreferenced", allIgnored.Hints[0].IgnoredReason)
	require.Len(t, allIgnored.SegmentDetails, 2)
	assert.Empty(t, allIgnored.SegmentDetails[0].Hints)
	assert.Empty(t, allIgnored.SegmentDetails[1].Hints)
}
