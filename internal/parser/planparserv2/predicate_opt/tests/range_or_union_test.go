package tests

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/exprutil"
	pt "github.com/milvus-io/milvus/internal/parser/planparserv2/internal/predicatetest"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/normalization"
	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestRewriteOrIntegerPointAndRange(t *testing.T) {
	// Exercise the typed replacement through the parser.
	pt.Switches(t)(true, true)
	helper := buildSchemaHelperForRewriteNullableT(t)
	for _, tc := range []struct{ input, want string }{
		{"Int64Field == 7 OR Int64Field > 3", "Int64Field >= 4"},
		{"Int64Field == 7 OR Int64Field > 7", "Int64Field >= 7"},
		{"Int64Field == 7 OR Int64Field >= 8", "Int64Field >= 7"},
		{"Int64Field == 7 OR Int64Field < 7", "Int64Field <= 7"},
		{"Int64Field == 7 OR Int64Field <= 6", "Int64Field <= 7"},
		{"Int64Field == 7 OR 8 <= Int64Field <= 10", "Int64Field >= 7 AND Int64Field <= 10"},
		{"Int64Field == 7 OR 7 < Int64Field < 10", "Int64Field >= 7 AND Int64Field <= 9"},
		{"Int64Field == 7 OR Int64Field == 6 OR Int64Field >= 8", "Int64Field >= 6"},
		{"Int64Field IN [7] OR Int64Field >= 8", "Int64Field >= 7"},
		{"NullableInt64Field == 7 OR NullableInt64Field >= 8", "NullableInt64Field >= 7"},
		{"Int64Field < 7 OR Int64Field == 7 OR Int64Field > 7", "true"},
	} {
		t.Run(tc.input, func(t *testing.T) {
			got, err := parser.ParseExpr(helper, tc.input, nil)
			require.NoError(t, err)
			// Build the expected tree without the typed optimizer under test.
			want := preparedPlan(t, helper, tc.want)
			require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
			require.True(t, proto.Equal(got, normalization.Normalize(proto.CloneOf(got))))
			again, err := builtin.Optimize(got, helper, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
			require.True(t, proto.Equal(got, again), "typed replacement must remain stable for this simplified fixture")
		})
	}
}

func TestRewriteVarCharEqualityAndRange(t *testing.T) {
	pt.Switches(t)(true, true)
	helper := buildSchemaHelperForRewriteNullableT(t)
	for _, tc := range []struct{ name, input, want string }{
		{"and_point_inside", `VarCharField == "aa" AND "a" <= VarCharField < "b"`, `VarCharField == "aa"`},
		{"and_point_on_open_endpoint", `VarCharField == "b" AND VarCharField < "b"`, "false"},
		{"nullable_and_point_inside", `NullableVarCharField == "aa" AND NullableVarCharField < "b"`, `NullableVarCharField == "aa"`},
		{"or_point_covered", `VarCharField == "aa" OR VarCharField < "b"`, `VarCharField < "b"`},
		{"or_closes_upper_bound", `VarCharField == "b" OR VarCharField < "b"`, `VarCharField <= "b"`},
		{"or_closes_lower_bound", `VarCharField == "b" OR "b" < VarCharField <= "z"`, `VarCharField >= "b" AND VarCharField <= "z"`},
		{"or_covers_domain", `VarCharField == "b" OR VarCharField < "b" OR VarCharField > "b"`, "true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parser.ParseExpr(helper, tc.input, nil)
			require.NoError(t, err)
			want := preparedPlan(t, helper, tc.want)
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

func TestRewriteOrIntegerPointAndRangePreservesGaps(t *testing.T) {
	column := edgeTestRangeColumn(schemapb.DataType_Int64)
	point := edgeTestUnaryRange(column, planpb.OpType_Equal, edgeTestIntValue(7))
	source := orUnionChain(orUnionRange(column, orUnionInterval{30, 35, true, true}), point,
		orUnionRange(column, orUnionInterval{20, 25, true, true}), orUnionRange(column, orUnionInterval{8, 10, true, true}))
	output, changed := pt.DomainMerge(t, source, rangeUnionSchema(t, column))
	require.True(t, changed)
	require.Equal(t, 6, pt.AtomCount(output))
	require.Equal(t, 6, scalarRangeLiteralCount(output))
	assertExactIntegerUnion(t, column, output, []orUnionInterval{{7, 10, true, true}, {20, 25, true, true}, {30, 35, true, true}})
	for x := int64(0); x <= 40; x++ {
		want := x >= 7 && x <= 10 || x >= 20 && x <= 25 || x >= 30 && x <= 35
		require.Equal(t, pt.Bool(want), pt.Eval(t, output, pt.Row{101: x}, nil), "x=%d", x)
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
	if binary := expr.GetBinaryExpr(); binary != nil && binary.GetOp() == planpb.BinaryExpr_LogicalOr {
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
			assertTypedRangeUnion(t, column, tc.input, tc.want, 2*len(tc.want))
		})
	}
}

// A missing/null numeric value is UNKNOWN for every source range and for the
// merged range. NOT must retain that UNKNOWN rather than turn it into true.
func TestRewriteOrRangeUnionNullableUnderNot(t *testing.T) {
	column := edgeTestRangeColumn(schemapb.DataType_Int64)
	column.Nullable = true
	input := []orUnionInterval{{4, 8, false, false}, {0, 3, true, true}, {2, 6, false, true}}
	assertTypedRangeUnion(t, column, input, []orUnionInterval{{0, 8, true, false}}, 2)
	parts := make([]*planpb.Expr, len(input))
	for i, interval := range input {
		parts[i] = orUnionRange(column, interval)
	}
	source := pt.Negate(orUnionChain(parts...))
	output, changed := pt.DomainMerge(t, source, rangeUnionSchema(t, column))
	require.True(t, changed)
	require.Equal(t, planpb.UnaryExpr_Not, output.GetUnaryExpr().GetOp())
	assertExactIntegerUnion(t, column, output.GetUnaryExpr().GetChild(), []orUnionInterval{{0, 8, true, false}})
	require.Equal(t, pt.Unknown, pt.Eval(t, output, pt.Row{}, nil))
	for x := int64(-1); x <= 9; x++ {
		require.Equal(t, pt.Bool(x < 0 || x >= 8), pt.Eval(t, output, pt.Row{101: x}, nil))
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
	source := orUnionChain(parts...)
	want := exprutil.BalanceLogicalExpr(proto.CloneOf(source))
	output := exprutil.BalanceLogicalExpr(normalization.Normalize(proto.CloneOf(source)))
	require.True(t, proto.Equal(want, output), "OR, paths, types and every bound must survive")
	got, err := builtin.Optimize(output, rangeUnionSchema(t, first), func(*planpb.Expr) error { return nil })
	require.NoError(t, err)
	expected := []*planpb.Expr{}
	for _, column := range []*planpb.ColumnInfo{first, second} {
		expected = append(expected, edgeTestLogical(planpb.BinaryExpr_LogicalAnd,
			edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestIntValue(0)),
			edgeTestUnaryRange(column, planpb.OpType_LessEqual, edgeTestIntValue(5))))
	}
	expected = append(expected, edgeTestLogical(planpb.BinaryExpr_LogicalAnd,
		edgeTestUnaryRange(first, planpb.OpType_GreaterEqual, edgeTestStringValue("a")),
		edgeTestUnaryRange(first, planpb.OpType_LessEqual, edgeTestStringValue("h"))))
	leaves := orUnionLeaves(got)
	require.Len(t, leaves, len(expected))
	for _, part := range expected {
		require.Equal(t, 1, pt.CountEqual(got, part), "missing exact range %s in %s", part, got)
	}
	rows := []pt.Row{{}, {101: map[string]any{}}}
	for _, value := range []any{nil, int64(-1), int64(0), 1.5, int64(5), 5.5, "a", "d", "h", "z", true, []any{}, math.NaN()} {
		for _, other := range []any{nil, int64(-1), 2.5, int64(5), "d"} {
			rows = append(rows, pt.Row{101: map[string]any{"value": value, "other": other}})
		}
	}
	pt.RequireSameThreeValued(t, source, got, rows, "different paths and contexts")
	pt.RequireSameThreeValued(t, pt.Negate(source), pt.Negate(got), rows, "NOT different paths and contexts")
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
			source := orUnionChain(parts...)
			requireUnmerged(t, source)
			schema := rangeUnionSchema(t, column)
			// Invalid native intervals violate a typed precondition; the parser rejects
			// them before optimization. Do not feed them to the trusted typed API.
			if tc.name == "invalid" || tc.name == "empty" {
				query := "4 <= x <= 1"
				if tc.name == "empty" {
					query = "1 <= x < 1"
				}
				_, err := parser.ParseExpr(schema, "(0 <= x <= 2) or (1 <= x <= 3) or ("+query+")", nil)
				require.ErrorIs(t, err, merr.ErrQueryPlan)
				require.ErrorContains(t, err, "invalid range")
				return
			}
			output := optimizeChecked(t, source, schema)
			want := edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestFloatValue(0))
			require.True(t, proto.Equal(want, output), "got %v", output)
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
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterEqual, kind: boundInt, intV: 0},
		&unaryBound{op: planpb.OpType_LessEqual, kind: boundInt, intV: 2*count - 1})
}

// Integer domains have no values between v and v+1, so [a,v] and [v+1,b]
// cover a gap-free range. The typed replacement may normalize integer bounds.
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
			literalLimit := 2 * len(tc.want)

			assertTypedRangeUnion(t, column, tc.input, tc.want, literalLimit)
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
			assertTypedRangeUnion(t, column, tc.input, tc.want, 2*len(tc.want))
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
			column := edgeTestRangeColumn(dataType)
			parts := tc.parts(column)
			source := orUnionChain(parts...)
			requireUnmerged(t, source)
			output := optimizeChecked(t, source, rangeUnionSchema(t, column))
			// Only like-typed points can share a term. No case may bridge the gap at 1.5.
			want := source
			switch tc.name {
			case "json_int":
				want = edgeTestTerm(column, edgeTestIntValue(1), edgeTestIntValue(2))
			case "json_int_float":
				want = edgeTestLogical(planpb.BinaryExpr_LogicalOr, edgeTestTerm(column, edgeTestIntValue(1)), edgeTestTerm(column, edgeTestFloatValue(2)))
			}
			require.True(t, proto.Equal(want, output), "want %v, got %v", want, output)
		})
	}
}

// Issue #54693: a range split into 1000 unit subranges must collapse back to
// one compact interval instead of a long membership list.
func TestRewriteOrRangeUnionSplitUnitRanges(t *testing.T) {
	const count = 1000
	parts := make([]string, count)
	for i := range parts {
		parts[i] = fmt.Sprintf("(Int64Field >= %d) and (Int64Field <= %d)", i+1, i+1)
	}
	expr, err := parser.ParseExpr(buildSchemaHelperForRewriteT(t), strings.Join(parts, " or "), nil)
	require.NoError(t, err)
	column := edgeTestRangeColumn(schemapb.DataType_Int64)
	expected := edgeTestLogical(planpb.BinaryExpr_LogicalAnd, edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestIntValue(1)), edgeTestUnaryRange(column, planpb.OpType_LessEqual, edgeTestIntValue(count)))
	require.True(t, proto.Equal(expected, expr), "expected %s; got %s", expected, expr)
	// Removing one point retains exactly that gap in two compact intervals.
	gapped := append(append([]string{}, parts[:499]...), parts[500:]...)
	expr, err = parser.ParseExpr(buildSchemaHelperForRewriteT(t), strings.Join(gapped, " or "), nil)
	require.NoError(t, err)
	expected = edgeTestLogical(planpb.BinaryExpr_LogicalOr, edgeTestLogical(planpb.BinaryExpr_LogicalAnd, edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestIntValue(1)), edgeTestUnaryRange(column, planpb.OpType_LessEqual, edgeTestIntValue(499))), edgeTestLogical(planpb.BinaryExpr_LogicalAnd, edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestIntValue(501)), edgeTestUnaryRange(column, planpb.OpType_LessEqual, edgeTestIntValue(count))))
	require.True(t, proto.Equal(expected, expr), "expected %s; got %s", expected, expr)
}

func rangeUnionSchema(t *testing.T, column *planpb.ColumnInfo) *typeutil.SchemaHelper {
	t.Helper()
	field := &schemapb.FieldSchema{FieldID: column.FieldId, Name: "x", DataType: column.DataType, ElementType: column.ElementType, Nullable: column.Nullable}
	collection := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
	if column.IsElementLevel {
		field.Name = "items[x]"
		collection = &schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{{FieldID: 100, Name: "items", Fields: []*schemapb.FieldSchema{field}}}}
	}
	schema, err := typeutil.CreateSchemaHelper(collection)
	require.NoError(t, err)
	return schema
}

// Reuse the interval corpus with a full-domain integer oracle and require actual
// reduction independently of the exported representation.
func assertTypedRangeUnion(t *testing.T, column *planpb.ColumnInfo, input, want []orUnionInterval, literalLimit int) {
	t.Helper()
	parts := make([]*planpb.Expr, len(input))
	for i, interval := range input {
		parts[i] = orUnionRange(column, interval)
		// Native BinaryRangeExpr requires ordered endpoints. Represent the
		// synthetic empty interval as comparisons, as the parser would.
		if interval.lower == interval.upper && (!interval.lowerInc || !interval.upperInc) {
			lower, upper := planpb.OpType_GreaterThan, planpb.OpType_LessThan
			if interval.lowerInc {
				lower = planpb.OpType_GreaterEqual
			}
			if interval.upperInc {
				upper = planpb.OpType_LessEqual
			}
			parts[i] = edgeTestLogical(planpb.BinaryExpr_LogicalAnd,
				edgeTestUnaryRange(column, lower, edgeTestIntValue(interval.lower)),
				edgeTestUnaryRange(column, upper, edgeTestIntValue(interval.upper)))
		}
	}
	source := orUnionChain(parts...)
	wrapped := source
	unwrap := func(e *planpb.Expr) *planpb.Expr { return e }
	if column.GetIsElementLevel() {
		wrapped = &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{StructName: "items", ElementExpr: source}}}
		unwrap = func(e *planpb.Expr) *planpb.Expr {
			require.NotNil(t, e.GetElementFilterExpr())
			require.Equal(t, "items", e.GetElementFilterExpr().StructName)
			return e.GetElementFilterExpr().ElementExpr
		}
	}

	output, changed := pt.DomainMerge(t, wrapped, rangeUnionSchema(t, column))
	output = unwrap(output)
	if len(want) < len(input) {
		require.True(t, changed, "replacement must reduce the interval group")
	}
	require.LessOrEqual(t, pt.AtomCount(output), 2*len(want))
	assertExactIntegerUnion(t, column, output, want)
	require.LessOrEqual(t, scalarRangeLiteralCount(output), literalLimit, "standalone expression must remain compact")
	validations := 0
	served, err := builtin.Optimize(wrapped, rangeUnionSchema(t, column), func(*planpb.Expr) error { validations++; return nil })
	require.NoError(t, err)
	require.Equal(t, 1, validations)
	served = unwrap(served)
	require.LessOrEqual(t, pt.AtomCount(served), 2*len(want))
	assertExactIntegerUnion(t, column, served, want)
	require.LessOrEqual(t, scalarRangeLiteralCount(served), literalLimit, "serving expression must remain compact")
	samples := map[int64]bool{}
	for _, interval := range append(append([]orUnionInterval{}, input...), want...) {
		for _, v := range []int64{interval.lower, interval.upper} {
			samples[v] = true
			if v > math.MinInt64 {
				samples[v-1] = true
			}
			if v < math.MaxInt64 {
				samples[v+1] = true
			}
		}
	}
	for x := range samples {
		if column.DataType == schemapb.DataType_Int8 && (x < -128 || x > 127) {
			continue
		}
		matches := false
		for _, interval := range want {
			matches = matches || ((x > interval.lower || x == interval.lower && interval.lowerInc) &&
				(x < interval.upper || x == interval.upper && interval.upperInc))
		}
		for _, expr := range []*planpb.Expr{source, output} {
			require.Equal(t, pt.Bool(matches), pt.Eval(t, expr, pt.Row{101: x}, nil), "x=%d", x)
			require.Equal(t, pt.Not(pt.Bool(matches)), pt.Eval(t, pt.Negate(expr), pt.Row{101: x}, nil))
		}
	}
	if column.Nullable {
		require.Equal(t, pt.Unknown, pt.Eval(t, output, pt.Row{}, nil))
		require.Equal(t, pt.Unknown, pt.Eval(t, pt.Negate(output), pt.Row{}, nil))
	}
}

func TestRewriteOrRangeUnionNullableJSONUnderNot(t *testing.T) {
	column := edgeTestRangeColumn(schemapb.DataType_JSON)
	column.Nullable = true
	parts := []*planpb.Expr{}
	for _, interval := range []orUnionInterval{{4, 8, false, false}, {0, 3, true, true}, {2, 6, false, true}} {
		parts = append(parts, orUnionRange(column, interval))
	}
	source := pt.Negate(orUnionChain(parts...))
	snapshot := proto.CloneOf(source)
	validations := 0
	served, err := builtin.Optimize(source, rangeUnionSchema(t, column), func(*planpb.Expr) error { validations++; return nil })
	require.NoError(t, err)
	require.Equal(t, 1, validations)
	want := pt.Negate(edgeTestLogical(planpb.BinaryExpr_LogicalAnd,
		edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestIntValue(0)),
		edgeTestUnaryRange(column, planpb.OpType_LessThan, edgeTestIntValue(8))))
	require.True(t, proto.Equal(want, served), "want %s, got %s", want, served)
	rows := []pt.Row{{}, {101: map[string]any{}}}
	for _, value := range []any{nil, "a", true, []any{}, map[string]any{}, int64(-1), int64(0), 1.5, int64(3), 3.5, int64(4), int64(6), 7.5, int64(8), math.NaN()} {
		rows = append(rows, pt.Row{101: map[string]any{"value": value}})
	}
	pt.RequireSameThreeValued(t, source, served, rows, "nullable JSON union under NOT")
	require.True(t, proto.Equal(snapshot, source))
}

// Integer comparisons/membership can change truth only at a literal boundary.
// Inspect the complete output grammar and its column descriptors, then check
// every boundary from BOTH the expected union and the candidate, its neighbors,
// and the domain extrema. This covers every constant-truth region of the integer
// domain, including unexpected new cut points; it is not a finite sample corpus.
func assertExactIntegerUnion(t *testing.T, column *planpb.ColumnInfo, output *planpb.Expr, want []orUnionInterval) {
	t.Helper()
	lower, upper := int64(math.MinInt64), int64(math.MaxInt64)
	kind := column.DataType
	if column.IsElementLevel && kind == schemapb.DataType_Array {
		kind = column.ElementType
	}
	switch kind {
	case schemapb.DataType_Int8:
		lower, upper = math.MinInt8, math.MaxInt8
	case schemapb.DataType_Int16:
		lower, upper = math.MinInt16, math.MaxInt16
	case schemapb.DataType_Int32:
		lower, upper = math.MinInt32, math.MaxInt32
	case schemapb.DataType_Int64:
	default:
		t.Fatalf("integer oracle cannot admit %v", column.DataType)
	}
	samples := map[int64]bool{lower: true, upper: true, 0: true}
	addBoundary := func(v int64) {
		samples[v] = true
		if v > math.MinInt64 {
			samples[v-1] = true
		}
		if v < math.MaxInt64 {
			samples[v+1] = true
		}
	}
	literal := func(value *planpb.GenericValue) {
		require.NotNil(t, value)
		require.IsType(t, &planpb.GenericValue_Int64Val{}, value.Val)
		addBoundary(value.GetInt64Val())
	}
	pt.WalkLogical(output, func(expr *planpb.Expr) {
		switch node := expr.Expr.(type) {
		case *planpb.Expr_BinaryExpr:
			require.Contains(t, []planpb.BinaryExpr_BinaryOp{planpb.BinaryExpr_LogicalAnd, planpb.BinaryExpr_LogicalOr}, node.BinaryExpr.Op)
		case *planpb.Expr_UnaryExpr:
			require.Equal(t, planpb.UnaryExpr_Not, node.UnaryExpr.Op)
		case *planpb.Expr_UnaryRangeExpr:
			u := node.UnaryRangeExpr
			require.True(t, proto.Equal(column, u.ColumnInfo), "column changed: %v", u.ColumnInfo)
			require.Contains(t, []planpb.OpType{planpb.OpType_Equal, planpb.OpType_NotEqual, planpb.OpType_GreaterThan, planpb.OpType_GreaterEqual, planpb.OpType_LessThan, planpb.OpType_LessEqual}, u.Op)
			literal(u.Value)
		case *planpb.Expr_BinaryRangeExpr:
			b := node.BinaryRangeExpr
			require.True(t, proto.Equal(column, b.ColumnInfo), "column changed: %v", b.ColumnInfo)
			literal(b.LowerValue)
			literal(b.UpperValue)
		case *planpb.Expr_TermExpr:
			term := node.TermExpr
			require.True(t, proto.Equal(column, term.ColumnInfo), "column changed: %v", term.ColumnInfo)
			require.False(t, term.IsInField)
			for _, value := range term.Values {
				literal(value)
			}
		case *planpb.Expr_AlwaysTrueExpr:
		default:
			t.Fatalf("unexpected integer union node %T", node)
		}
	})
	for _, interval := range want {
		addBoundary(interval.lower)
		addBoundary(interval.upper)
	}
	for x := range samples {
		if x < lower || x > upper {
			continue
		}
		matches := false
		for _, interval := range want {
			matches = matches || ((x > interval.lower || x == interval.lower && interval.lowerInc) &&
				(x < interval.upper || x == interval.upper && interval.upperInc))
		}
		require.Equal(t, pt.Bool(matches), pt.Eval(t, output, pt.Row{column.FieldId: x}, nil), "x=%d output=%v", x, output)
		require.Equal(t, pt.Not(pt.Bool(matches)), pt.Eval(t, pt.Negate(output), pt.Row{column.FieldId: x}, nil), "NOT, x=%d", x)
	}
	if column.Nullable {
		require.Equal(t, pt.Unknown, pt.Eval(t, output, pt.Row{}, nil))
		require.Equal(t, pt.Unknown, pt.Eval(t, pt.Negate(output), pt.Row{}, nil))
	}
}

func scalarRangeLiteralCount(expr *planpb.Expr) int {
	count := 0
	pt.WalkLogical(expr, func(node *planpb.Expr) {
		switch {
		case node.GetUnaryRangeExpr() != nil:
			count++
		case node.GetBinaryRangeExpr() != nil:
			count += 2
		case node.GetTermExpr() != nil:
			count += len(node.GetTermExpr().Values)
		}
	})
	return count
}
