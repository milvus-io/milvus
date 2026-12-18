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
