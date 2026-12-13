package rewriter_test

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/rewriter"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func TestRewriteOrIntegerPointAndRange(t *testing.T) {
	helper := buildSchemaHelperForRewriteNullableT(t)
	for _, tc := range []struct{ input, want string }{
		{"Int64Field == 7 OR Int64Field > 3", "Int64Field > 3"},
		{"Int64Field == 7 OR Int64Field > 7", "Int64Field >= 7"},
		{"Int64Field == 7 OR Int64Field >= 8", "Int64Field >= 7"},
		{"Int64Field == 7 OR Int64Field < 7", "Int64Field <= 7"},
		{"Int64Field == 7 OR Int64Field <= 6", "Int64Field <= 7"},
		{"Int64Field == 7 OR 8 <= Int64Field <= 10", "7 <= Int64Field <= 10"},
		{"Int64Field == 7 OR 7 < Int64Field < 10", "7 <= Int64Field < 10"},
		{"Int64Field == 7 OR Int64Field == 6 OR Int64Field >= 8", "Int64Field >= 6"},
		{"Int64Field IN [7] OR Int64Field >= 8", "Int64Field >= 7"},
		{"NullableInt64Field == 7 OR NullableInt64Field >= 8", "NullableInt64Field >= 7"},
		{"Int64Field < 7 OR Int64Field == 7 OR Int64Field > 7", "true"},
	} {
		t.Run(tc.input, func(t *testing.T) {
			got, err := parser.ParseExpr(helper, tc.input, nil)
			require.NoError(t, err)
			want, err := parser.ParseExpr(helper, tc.want, nil)
			require.NoError(t, err)
			require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
			require.True(t, proto.Equal(got, rewriter.RewriteExprWithConfig(proto.CloneOf(got), true)))
		})
	}
}

func TestRewriteVarCharEqualityAndRange(t *testing.T) {
	helper := buildSchemaHelperForRewriteNullableT(t)
	for _, tc := range []struct{ name, input, want string }{
		{"and_point_inside", `VarCharField == "aa" AND "a" <= VarCharField < "b"`, `VarCharField == "aa"`},
		{"and_point_on_open_endpoint", `VarCharField == "b" AND VarCharField < "b"`, "false"},
		{"nullable_and_point_inside", `NullableVarCharField == "aa" AND NullableVarCharField < "b"`, `NullableVarCharField == "aa"`},
		{"or_point_covered", `VarCharField == "aa" OR VarCharField < "b"`, `VarCharField < "b"`},
		{"or_closes_upper_bound", `VarCharField == "b" OR VarCharField < "b"`, `VarCharField <= "b"`},
		{"or_closes_lower_bound", `VarCharField == "b" OR "b" < VarCharField <= "z"`, `"b" <= VarCharField <= "z"`},
		{"or_covers_domain", `VarCharField == "b" OR VarCharField < "b" OR VarCharField > "b"`, "true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parser.ParseExpr(helper, tc.input, nil)
			require.NoError(t, err)
			want, err := parser.ParseExpr(helper, tc.want, nil)
			require.NoError(t, err)
			require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
		})
	}

	for _, input := range []string{
		`VarCharField <= "a" OR VarCharField == "b"`, // "aa" must still fail.
		`NullableVarCharField == "b" AND NullableVarCharField < "b"`,
		`NullableVarCharField == "b" OR NullableVarCharField < "b" OR NullableVarCharField > "b"`,
	} {
		t.Run(input, func(t *testing.T) {
			got, err := parser.ParseExpr(helper, input, nil)
			require.NoError(t, err)
			require.NotNil(t, got.GetBinaryExpr())
		})
	}
}

func TestRewriteOrIntegerPointAndRangePreservesGapsAndOrder(t *testing.T) {
	column := edgeTestRangeColumn(schemapb.DataType_Int64)
	point := edgeTestUnaryRange(column, planpb.OpType_Equal, edgeTestIntValue(7))
	first := orUnionRange(column, orUnionInterval{30, 35, true, true})
	last := orUnionRange(column, orUnionInterval{20, 25, true, true})
	got := rewriter.RewriteExprWithConfig(orUnionChain(first, point, last,
		orUnionRange(column, orUnionInterval{8, 10, true, true})), true)
	want := []*planpb.Expr{first, orUnionRange(column, orUnionInterval{7, 10, true, true}), last}
	leaves := orUnionLeaves(got)
	require.Len(t, leaves, len(want))
	for i, leaf := range leaves {
		require.True(t, proto.Equal(want[i], leaf), "want %v, got %v", want[i], leaf)
	}
}

type orUnionInterval struct {
	lower, upper       int64
	lowerInc, upperInc bool
}

func orUnionRange(column *planpb.ColumnInfo, interval orUnionInterval) *planpb.Expr {
	expr := edgeTestBinaryRange(column, edgeTestIntValue(interval.lower), edgeTestIntValue(interval.upper))
	expr.GetBinaryRangeExpr().LowerInclusive = interval.lowerInc
	expr.GetBinaryRangeExpr().UpperInclusive = interval.upperInc
	return expr
}

func orUnionChain(parts ...*planpb.Expr) *planpb.Expr {
	root := parts[0]
	for _, part := range parts[1:] {
		root = edgeTestLogical(planpb.BinaryExpr_LogicalOr, root, part)
	}
	return root
}

func orUnionLeaves(expr *planpb.Expr) []*planpb.Expr {
	if binary := expr.GetBinaryExpr(); binary != nil {
		return append(orUnionLeaves(binary.GetLeft()), orUnionLeaves(binary.GetRight())...)
	}
	return []*planpb.Expr{expr}
}

func TestRewriteOrRangeUnionManyIntervals(t *testing.T) {
	column := edgeTestRangeColumn(schemapb.DataType_Int64)
	for _, tc := range []struct {
		name  string
		input []orUnionInterval
		want  []orUnionInterval
	}{
		{"unsorted_overlap", []orUnionInterval{{4, 9, true, true}, {0, 3, true, true}, {2, 6, true, true}}, []orUnionInterval{{0, 9, true, true}}},
		{"inclusive_adjacent", []orUnionInterval{{0, 1, true, false}, {1, 2, true, true}, {2, 3, false, true}}, []orUnionInterval{{0, 3, true, true}}},
		{"exclusive_adjacent", []orUnionInterval{{0, 1, true, false}, {1, 2, false, false}, {2, 3, false, true}}, []orUnionInterval{{0, 1, true, false}, {1, 2, false, false}, {2, 3, false, true}}},
		{"equal_lower", []orUnionInterval{{0, 4, true, false}, {0, 5, false, true}, {1, 3, false, true}}, []orUnionInterval{{0, 5, true, true}}},
		{"equal_upper", []orUnionInterval{{0, 5, true, false}, {1, 5, true, true}, {2, 4, true, false}}, []orUnionInterval{{0, 5, true, true}}},
		{"contained", []orUnionInterval{{0, 10, true, false}, {2, 4, true, true}, {5, 8, true, true}}, []orUnionInterval{{0, 10, true, false}}},
		{"disjoint_clusters", []orUnionInterval{{20, 21, true, true}, {1, 3, true, true}, {12, 15, true, true}, {0, 2, true, true}, {10, 13, true, true}}, []orUnionInterval{{0, 3, true, true}, {10, 15, true, true}, {20, 21, true, true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parts := make([]*planpb.Expr, len(tc.input))
			for i, interval := range tc.input {
				parts[i] = orUnionRange(column, interval)
			}
			output := rewriter.RewriteExprWithConfig(orUnionChain(parts...), true)
			var got []orUnionInterval
			for _, leaf := range orUnionLeaves(output) {
				predicate := leaf.GetBinaryRangeExpr()
				require.NotNil(t, predicate)
				got = append(got, orUnionInterval{predicate.GetLowerValue().GetInt64Val(), predicate.GetUpperValue().GetInt64Val(), predicate.GetLowerInclusive(), predicate.GetUpperInclusive()})
			}
			require.ElementsMatch(t, tc.want, got)
			for sample := int64(-1); sample <= 22; sample++ {
				matches := func(intervals []orUnionInterval) bool {
					for _, interval := range intervals {
						if (sample > interval.lower || sample == interval.lower && interval.lowerInc) &&
							(sample < interval.upper || sample == interval.upper && interval.upperInc) {
							return true
						}
					}
					return false
				}
				require.Equal(t, matches(tc.input), matches(got), "sample=%d", sample)
			}
		})
	}
}

// A missing/null numeric value is UNKNOWN for every source range and for the
// merged range. NOT must retain that UNKNOWN rather than turn it into true.
func TestRewriteOrRangeUnionNullableUnderNot(t *testing.T) {
	for _, dataType := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_JSON} {
		t.Run(dataType.String(), func(t *testing.T) {
			column := edgeTestRangeColumn(dataType)
			column.Nullable = true
			input := []orUnionInterval{{4, 8, false, false}, {0, 3, true, true}, {2, 6, false, true}}
			parts := make([]*planpb.Expr, len(input))
			for i, interval := range input {
				parts[i] = orUnionRange(column, interval)
			}
			output := rewriter.RewriteExprWithConfig(&planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{
				Op: planpb.UnaryExpr_Not, Child: orUnionChain(parts...),
			}}}, true)
			not := output.GetUnaryExpr()
			require.NotNil(t, not)
			require.Equal(t, planpb.UnaryExpr_Not, not.GetOp())
			merged := not.GetChild().GetBinaryRangeExpr()
			require.NotNil(t, merged)
			require.Same(t, column, merged.GetColumnInfo())
			require.True(t, merged.GetColumnInfo().GetNullable())
			require.Equal(t, column.GetNestedPath(), merged.GetColumnInfo().GetNestedPath())
			require.False(t, rewriter.IsAlwaysTrueExpr(output))
			require.False(t, rewriter.IsAlwaysFalseExpr(output))
			require.Equal(t, int64(0), merged.GetLowerValue().GetInt64Val())
			require.Equal(t, int64(8), merged.GetUpperValue().GetInt64Val())
		})
	}
}

func TestRewriteOrRangeUnionKeepsColumnsAndJSONKindsSeparate(t *testing.T) {
	first := edgeTestRangeColumn(schemapb.DataType_JSON)
	second := edgeTestRangeColumn(schemapb.DataType_JSON)
	second.NestedPath = []string{"other"}
	parts := []*planpb.Expr{}
	for _, column := range []*planpb.ColumnInfo{first, second} {
		for i := int64(0); i < 3; i++ {
			parts = append(parts, orUnionRange(column, orUnionInterval{i, i + 3, true, true}))
		}
	}
	for _, bounds := range [][2]string{{"a", "d"}, {"c", "f"}, {"e", "h"}} {
		parts = append(parts, edgeTestBinaryRange(first, edgeTestStringValue(bounds[0]), edgeTestStringValue(bounds[1])))
	}
	output := rewriter.RewriteExprWithConfig(orUnionChain(parts...), true)
	leaves := orUnionLeaves(output)
	require.Len(t, leaves, 3)
	seen := map[string]bool{}
	for _, leaf := range leaves {
		predicate := leaf.GetBinaryRangeExpr()
		require.NotNil(t, predicate)
		key := fmt.Sprint(predicate.GetColumnInfo().GetNestedPath())
		if _, ok := predicate.GetLowerValue().GetVal().(*planpb.GenericValue_StringVal); ok {
			key += "/string"
			require.Equal(t, "a", predicate.GetLowerValue().GetStringVal())
			require.Equal(t, "h", predicate.GetUpperValue().GetStringVal())
		} else {
			key += "/numeric"
			require.Equal(t, int64(0), predicate.GetLowerValue().GetInt64Val())
			require.Equal(t, int64(5), predicate.GetUpperValue().GetInt64Val())
		}
		seen[key] = true
	}
	require.Len(t, seen, 3)
}

func TestRewriteOrRangeUnionSkipsUnsafeGroups(t *testing.T) {
	for _, tc := range []struct {
		name string
		part func(*planpb.ColumnInfo) *planpb.Expr
	}{
		{"unbounded", func(column *planpb.ColumnInfo) *planpb.Expr {
			return edgeTestUnaryRange(column, planpb.OpType_GreaterThan, edgeTestFloatValue(1))
		}},
		{"infinite", func(column *planpb.ColumnInfo) *planpb.Expr {
			return edgeTestBinaryRange(column, edgeTestFloatValue(0), edgeTestFloatValue(math.Inf(1)))
		}},
		{"invalid", func(column *planpb.ColumnInfo) *planpb.Expr {
			return edgeTestBinaryRange(column, edgeTestFloatValue(4), edgeTestFloatValue(1))
		}},
		{"empty", func(column *planpb.ColumnInfo) *planpb.Expr {
			part := edgeTestBinaryRange(column, edgeTestFloatValue(1), edgeTestFloatValue(1))
			part.GetBinaryRangeExpr().UpperInclusive = false
			return part
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			column := edgeTestRangeColumn(schemapb.DataType_Double)
			column.Nullable = true
			parts := []*planpb.Expr{
				edgeTestBinaryRange(column, edgeTestFloatValue(0), edgeTestFloatValue(2)),
				edgeTestBinaryRange(column, edgeTestFloatValue(1), edgeTestFloatValue(3)),
				tc.part(column),
			}
			output := rewriter.RewriteExprWithConfig(orUnionChain(parts...), true)
			require.Len(t, orUnionLeaves(output), len(parts))
		})
	}
}

func TestRewriteOrRangeUnionLargeParserChain(t *testing.T) {
	const count = 6000
	parts := make([]string, count)
	for i := range parts {
		parts[i] = fmt.Sprintf("(%d <= Int64Field <= %d)", count-i-1, 2*count-i-1)
	}
	expr, err := parser.ParseExpr(buildSchemaHelperForRewriteT(t), strings.Join(parts, " OR "), nil)
	require.NoError(t, err)
	merged := expr.GetBinaryRangeExpr()
	require.NotNil(t, merged)
	require.Equal(t, int64(0), merged.GetLowerValue().GetInt64Val())
	require.Equal(t, int64(2*count-1), merged.GetUpperValue().GetInt64Val())
	require.True(t, merged.GetLowerInclusive())
	require.True(t, merged.GetUpperInclusive())
}

// Integer domains have no values between v and v+1, so [a,v] and [v+1,b]
// cover a gap-free range. The rewriter decides adjacency from the
// inclusive-normalized bounds but emits only literals that appear in the input.
func TestRewriteOrRangeUnionIntegerAdjacent(t *testing.T) {
	for _, tc := range []struct {
		name   string
		column *planpb.ColumnInfo
		input  []orUnionInterval
		want   []orUnionInterval
	}{
		{"unit_ranges", edgeTestRangeColumn(schemapb.DataType_Int64), []orUnionInterval{{3, 3, true, true}, {1, 1, true, true}, {2, 2, true, true}}, []orUnionInterval{{1, 3, true, true}}},
		{"gap_kept", edgeTestRangeColumn(schemapb.DataType_Int64), []orUnionInterval{{1, 2, true, true}, {4, 5, true, true}, {3, 3, false, true}}, []orUnionInterval{{1, 2, true, true}, {3, 3, false, true}, {4, 5, true, true}}},
		{"exclusive_outer_bounds", edgeTestRangeColumn(schemapb.DataType_Int64), []orUnionInterval{{0, 4, false, true}, {5, 8, true, false}}, []orUnionInterval{{0, 8, false, false}}},
		{"exclusive_chain", edgeTestRangeColumn(schemapb.DataType_Int64), []orUnionInterval{{0, 5, true, false}, {5, 6, true, true}, {7, 9, true, false}, {10, 12, false, true}}, []orUnionInterval{{0, 9, true, false}, {10, 12, false, true}}},
		{"exclusive_both_gap", edgeTestRangeColumn(schemapb.DataType_Int64), []orUnionInterval{{0, 5, true, false}, {5, 8, false, true}}, []orUnionInterval{{0, 5, true, false}, {5, 8, false, true}}},
		{"int8_limits", edgeTestRangeColumn(schemapb.DataType_Int8), []orUnionInterval{{-128, -1, true, true}, {0, 126, true, true}, {127, 127, true, true}}, []orUnionInterval{{-128, 127, true, true}}},
		{"int32_mixed", edgeTestRangeColumn(schemapb.DataType_Int32), []orUnionInterval{{10, 20, true, true}, {21, 30, true, false}, {29, 40, true, true}}, []orUnionInterval{{10, 40, true, true}}},
		{"int16_chain", edgeTestRangeColumn(schemapb.DataType_Int16), []orUnionInterval{{5, 9, true, true}, {-3, 4, true, true}, {10, 12, true, false}}, []orUnionInterval{{-3, 12, true, false}}},
		{"array_int64_element_level", &planpb.ColumnInfo{
			FieldId:        101,
			DataType:       schemapb.DataType_Array,
			ElementType:    schemapb.DataType_Int64,
			IsElementLevel: true,
		}, []orUnionInterval{{4, 6, true, true}, {0, 3, true, true}, {8, 9, true, true}}, []orUnionInterval{{0, 6, true, true}, {8, 9, true, true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			column := tc.column
			parts := make([]*planpb.Expr, len(tc.input))
			for i, interval := range tc.input {
				parts[i] = orUnionRange(column, interval)
			}
			output := rewriter.RewriteExprWithConfig(orUnionChain(parts...), true)
			var got []orUnionInterval
			for _, leaf := range orUnionLeaves(output) {
				predicate := leaf.GetBinaryRangeExpr()
				require.NotNil(t, predicate)
				require.Equal(t, column.GetDataType(), predicate.GetColumnInfo().GetDataType())
				require.Equal(t, column.GetIsElementLevel(), predicate.GetColumnInfo().GetIsElementLevel())
				got = append(got, orUnionInterval{predicate.GetLowerValue().GetInt64Val(), predicate.GetUpperValue().GetInt64Val(), predicate.GetLowerInclusive(), predicate.GetUpperInclusive()})
			}
			require.ElementsMatch(t, tc.want, got)
			matches := func(sample int64, intervals []orUnionInterval) bool {
				for _, interval := range intervals {
					if (sample > interval.lower || sample == interval.lower && interval.lowerInc) &&
						(sample < interval.upper || sample == interval.upper && interval.upperInc) {
						return true
					}
				}
				return false
			}
			for sample := int64(-130); sample <= 130; sample++ {
				require.Equal(t, matches(sample, tc.input), matches(sample, got), "sample=%d", sample)
			}
		})
	}
}

func TestRewriteOrRangeUnionIntegerAdjacentAtInt64Limits(t *testing.T) {
	column := edgeTestRangeColumn(schemapb.DataType_Int64)
	for _, tc := range []struct {
		name  string
		input []orUnionInterval
		want  []orUnionInterval
	}{
		{"max", []orUnionInterval{{math.MaxInt64 - 2, math.MaxInt64 - 1, true, true}, {math.MaxInt64, math.MaxInt64, true, true}}, []orUnionInterval{{math.MaxInt64 - 2, math.MaxInt64, true, true}}},
		{"min", []orUnionInterval{{math.MinInt64, math.MinInt64, true, true}, {math.MinInt64 + 1, math.MinInt64 + 2, true, true}}, []orUnionInterval{{math.MinInt64, math.MinInt64 + 2, true, true}}},
		{"max_exclusive_gap", []orUnionInterval{{math.MaxInt64 - 3, math.MaxInt64 - 1, true, false}, {math.MaxInt64 - 1, math.MaxInt64, false, true}}, []orUnionInterval{{math.MaxInt64 - 3, math.MaxInt64 - 1, true, false}, {math.MaxInt64 - 1, math.MaxInt64, false, true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parts := make([]*planpb.Expr, len(tc.input))
			for i, interval := range tc.input {
				parts[i] = orUnionRange(column, interval)
			}
			output := rewriter.RewriteExprWithConfig(orUnionChain(parts...), true)
			var got []orUnionInterval
			for _, leaf := range orUnionLeaves(output) {
				predicate := leaf.GetBinaryRangeExpr()
				require.NotNil(t, predicate)
				got = append(got, orUnionInterval{predicate.GetLowerValue().GetInt64Val(), predicate.GetUpperValue().GetInt64Val(), predicate.GetLowerInclusive(), predicate.GetUpperInclusive()})
			}
			require.ElementsMatch(t, tc.want, got)
		})
	}
}

// JSON numbers and float columns can hold values between two integer
// literals, so integer adjacency must not merge them.
func TestRewriteOrRangeUnionNonIntegerAdjacentKept(t *testing.T) {
	for _, tc := range []struct {
		name  string
		parts func(*planpb.ColumnInfo) []*planpb.Expr
	}{
		{"json_int", func(column *planpb.ColumnInfo) []*planpb.Expr {
			return []*planpb.Expr{
				edgeTestBinaryRange(column, edgeTestIntValue(1), edgeTestIntValue(1)),
				edgeTestBinaryRange(column, edgeTestIntValue(2), edgeTestIntValue(2)),
			}
		}},
		{"json_int_float", func(column *planpb.ColumnInfo) []*planpb.Expr {
			return []*planpb.Expr{
				edgeTestBinaryRange(column, edgeTestIntValue(1), edgeTestIntValue(1)),
				edgeTestBinaryRange(column, edgeTestFloatValue(2), edgeTestFloatValue(2)),
			}
		}},
		{"double", func(column *planpb.ColumnInfo) []*planpb.Expr {
			return []*planpb.Expr{
				edgeTestBinaryRange(column, edgeTestIntValue(1), edgeTestIntValue(1)),
				edgeTestBinaryRange(column, edgeTestIntValue(2), edgeTestIntValue(2)),
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataType := schemapb.DataType_JSON
			if tc.name == "double" {
				dataType = schemapb.DataType_Double
			}
			parts := tc.parts(edgeTestRangeColumn(dataType))
			output := rewriter.RewriteExprWithConfig(orUnionChain(parts...), true)
			require.Len(t, orUnionLeaves(output), len(parts))
		})
	}
}

// Issue #54693: a range split into 1000 unit subranges must collapse back to
// one range check instead of 1000.
func TestRewriteOrRangeUnionSplitUnitRanges(t *testing.T) {
	const count = 1000
	parts := make([]string, count)
	for i := range parts {
		parts[i] = fmt.Sprintf("(Int64Field >= %d) and (Int64Field <= %d)", i+1, i+1)
	}
	expr, err := parser.ParseExpr(buildSchemaHelperForRewriteT(t), strings.Join(parts, " or "), nil)
	require.NoError(t, err)
	merged := expr.GetBinaryRangeExpr()
	require.NotNil(t, merged, "got %d leaves", len(orUnionLeaves(expr)))
	require.Equal(t, int64(1), merged.GetLowerValue().GetInt64Val())
	require.Equal(t, int64(count), merged.GetUpperValue().GetInt64Val())
	require.True(t, merged.GetLowerInclusive())
	require.True(t, merged.GetUpperInclusive())

	// Removing one subrange leaves a gap, so two ranges remain.
	gapped := append(append([]string{}, parts[:499]...), parts[500:]...)
	expr, err = parser.ParseExpr(buildSchemaHelperForRewriteT(t), strings.Join(gapped, " or "), nil)
	require.NoError(t, err)
	require.Len(t, orUnionLeaves(expr), 2)
}
