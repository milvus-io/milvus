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
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// false < unknown < true gives SQL three-valued AND/OR as min/max.
// This oracle evaluates plan nodes independently of the rewrite helpers.
func evalInNotEqualPlan(t *testing.T, expr *planpb.Expr, value *int64, fieldID int64, nullable bool) int {
	t.Helper()
	checkColumn := func(col *planpb.ColumnInfo) {
		require.NotNil(t, col)
		require.Equal(t, fieldID, col.GetFieldId())
		require.Equal(t, schemapb.DataType_Int64, col.GetDataType())
		require.Equal(t, nullable, col.GetNullable())
	}
	truth := func(matched bool) int {
		if value == nil {
			return 1
		}
		if matched {
			return 2
		}
		return 0
	}
	switch node := expr.GetExpr().(type) {
	case *planpb.Expr_AlwaysTrueExpr:
		return 2
	case *planpb.Expr_UnaryExpr:
		require.Equal(t, planpb.UnaryExpr_Not, node.UnaryExpr.GetOp())
		return 2 - evalInNotEqualPlan(t, node.UnaryExpr.GetChild(), value, fieldID, nullable)
	case *planpb.Expr_BinaryExpr:
		left := evalInNotEqualPlan(t, node.BinaryExpr.GetLeft(), value, fieldID, nullable)
		right := evalInNotEqualPlan(t, node.BinaryExpr.GetRight(), value, fieldID, nullable)
		if node.BinaryExpr.GetOp() == planpb.BinaryExpr_LogicalAnd {
			return min(left, right)
		}
		require.Equal(t, planpb.BinaryExpr_LogicalOr, node.BinaryExpr.GetOp())
		return max(left, right)
	case *planpb.Expr_TermExpr:
		checkColumn(node.TermExpr.GetColumnInfo())
		require.False(t, node.TermExpr.GetIsInField())
		require.NotEmpty(t, node.TermExpr.GetValues(), "NULL-sensitive contradictions must retain a nonempty predicate")
		matched := false
		for _, item := range node.TermExpr.GetValues() {
			require.IsType(t, &planpb.GenericValue_Int64Val{}, item.GetVal())
			matched = matched || value != nil && *value == item.GetInt64Val()
		}
		return truth(matched)
	case *planpb.Expr_UnaryRangeExpr:
		checkColumn(node.UnaryRangeExpr.GetColumnInfo())
		require.IsType(t, &planpb.GenericValue_Int64Val{}, node.UnaryRangeExpr.GetValue().GetVal())
		if value == nil {
			return truth(false)
		}
		right := node.UnaryRangeExpr.GetValue().GetInt64Val()
		switch node.UnaryRangeExpr.GetOp() {
		case planpb.OpType_Equal:
			return truth(*value == right)
		case planpb.OpType_NotEqual:
			return truth(*value != right)
		case planpb.OpType_GreaterThan:
			return truth(*value > right)
		case planpb.OpType_GreaterEqual:
			return truth(*value >= right)
		case planpb.OpType_LessThan:
			return truth(*value < right)
		case planpb.OpType_LessEqual:
			return truth(*value <= right)
		default:
			t.Fatalf("unexpected comparison: %v", node.UnaryRangeExpr.GetOp())
			return 0
		}
	case *planpb.Expr_BinaryRangeExpr:
		predicate := node.BinaryRangeExpr
		checkColumn(predicate.GetColumnInfo())
		if value == nil {
			return truth(false)
		}
		lower, upper := predicate.GetLowerValue().GetInt64Val(), predicate.GetUpperValue().GetInt64Val()
		return truth((*value > lower || (*value == lower && predicate.GetLowerInclusive())) &&
			(*value < upper || (*value == upper && predicate.GetUpperInclusive())))
	default:
		t.Fatalf("unexpected executable predicate: %T", node)
		return 0
	}
}

func TestRewriteInNotEqualThreeValuedSemantics(t *testing.T) {
	cases := []struct {
		name, filter string
		matches      func(int64) bool
	}{
		{"and_removes_one", "%s IN [1,2,3] AND %s != 2", func(x int64) bool { return (x == 1 || x == 2 || x == 3) && x != 2 }},
		{"and_excludes_all", "%s IN [1,2] AND %s != 1 AND %s != 2", func(x int64) bool { return (x == 1 || x == 2) && x != 1 && x != 2 }},
		{"and_not_in_disjoint", "%s IN [1,2] AND %s NOT IN [3,4]", func(x int64) bool { return x == 1 || x == 2 }},
		{"and_not_in_overlap", "%s IN [1,2,3] AND %s NOT IN [2,4]", func(x int64) bool { return x == 1 || x == 3 }},
		{"and_not_in_excludes_all", "%s IN [1,2] AND %s NOT IN [1,2,3]", func(int64) bool { return false }},
		{"and_equal_not_in_disjoint", "%s == 1 AND %s NOT IN [2,3]", func(x int64) bool { return x == 1 }},
		{"and_equal_not_in_overlap", "%s IN [1] AND %s NOT IN [1,2]", func(int64) bool { return false }},
		{"and_equalities_conflict", "%s == 1 AND %s == 2", func(int64) bool { return false }},
		{"and_equality_in_range", "%s == 2 AND 1 < %s <= 2", func(x int64) bool { return x == 2 }},
		{"and_equality_out_of_range", "%s == 2 AND 1 < %s < 2", func(int64) bool { return false }},
		{"and_not_in_union", "%s NOT IN [1,2] AND %s NOT IN [2,3] AND %s != 4", func(x int64) bool { return x < 1 || x > 4 }},
		{"or_not_in", "%s IN [1,2] OR %s NOT IN [2,3]", func(x int64) bool { return x != 3 }},
		{"or_eq_not_in", "%s == 2 OR %s NOT IN [2,3]", func(x int64) bool { return x != 3 }},
		{"or_eq_in_not_in", "%s == 2 OR %s IN [1,3] OR %s NOT IN [1,2,3,4]", func(x int64) bool { return x != 4 }},
		{"or_eq_cancels_singleton_exclusion", "%s == 2 OR %s NOT IN [2]", func(int64) bool { return true }},
		{"or_point_open_bound", "%s == 2 OR %s > 2", func(x int64) bool { return x >= 2 }},
		{"or_point_bounded", "%s == 2 OR 3 <= %s <= 4", func(x int64) bool { return x >= 2 && x <= 4 }},
		{"or_point_gap", "%s == 2 OR %s >= 4", func(x int64) bool { return x == 2 || x >= 4 }},
		{"or_multiple_points", "(%s == 2 OR %s == 3) OR %s >= 4", func(x int64) bool { return x >= 2 }},
		{"or_point_fills_domain", "%s < 2 OR %s == 2 OR %s > 2", func(int64) bool { return true }},
		{"or_in_cancels_exclusion", "%s IN [1,2,3] OR %s NOT IN [2,3]", func(int64) bool { return true }},
		{"or_not_in_intersection", "%s NOT IN [1,2,3] OR %s NOT IN [2,3,4]", func(x int64) bool { return x != 2 && x != 3 }},
		{"or_not_in_empty_intersection", "%s NOT IN [1,2] OR %s NOT IN [3,4]", func(int64) bool { return true }},
		{"or_mixed_exclusions", "%s NOT IN [1,2,3] OR %s != 2 OR %s IN [1,3]", func(x int64) bool { return x != 2 }},
		{"or_hit", "%s IN [1,2] OR %s != 1", func(x int64) bool { return x == 1 || x == 2 || x != 1 }},
		{"or_miss", "%s IN [1,2] OR %s != 3", func(x int64) bool { return x == 1 || x == 2 || x != 3 }},
		{"multiple_terms_keep_constraints", "%s IN [1,2] AND %s IN [3,4] AND %s != 1", func(x int64) bool { return (x == 1 || x == 2) && (x == 3 || x == 4) && x != 1 }},
		{"multiple_terms_partial_exclusion", "%s IN [1,2,3] AND %s IN [2,3,4] AND %s != 2", func(x int64) bool { return (x == 1 || x == 2 || x == 3) && (x == 2 || x == 3 || x == 4) && x != 2 }},
		{"or_two_exclusions", "%s IN [1,2] OR %s != 3 OR %s != 4", func(int64) bool { return true }},
	}
	for _, nullable := range []bool{false, true} {
		helper := buildSchemaHelperForRewriteNullableT(t)
		fieldName := "Int64Field"
		if nullable {
			fieldName = "NullableInt64Field"
		}
		field, err := helper.GetFieldFromName(fieldName)
		require.NoError(t, err)
		for _, tc := range cases {
			for _, negate := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/nullable=%t/not=%t", tc.name, nullable, negate), func(t *testing.T) {
					// Substitute each source operand without building expectations from the plan.
					filter := strings.ReplaceAll(tc.filter, "%s", fieldName)
					if negate {
						filter = "NOT (" + filter + ")"
					}
					expr, err := parser.ParseExpr(helper, filter, nil)
					require.NoError(t, err)
					for x := int64(0); x <= 5; x++ {
						want := 0
						if tc.matches(x) {
							want = 2
						}
						if negate {
							want = 2 - want
						}
						require.Equal(t, want, evalInNotEqualPlan(t, expr, &x, field.GetFieldID(), nullable), "row=%d filter=%s plan=%v", x, filter, expr)
					}
					if nullable {
						require.Equal(t, 1, evalInNotEqualPlan(t, expr, nil, field.GetFieldID(), true), "NULL filter=%s plan=%v", filter, expr)
					}
				})
			}
		}
	}
}

func TestRewriteAndInWithNotIn(t *testing.T) {
	helper := buildSchemaHelperForRewriteNullableT(t)
	cases := []struct {
		name, filter, want string
	}{
		{"disjoint", "Int64Field IN [3,1,2,1] AND Int64Field NOT IN [9,8]", "Int64Field IN [1,2,3]"},
		{"partial_overlap", "Int64Field NOT IN [4,2,2] AND Int64Field IN [3,2,1]", "Int64Field IN [1,3]"},
		{"empty_difference", "Int64Field IN [2,1] AND Int64Field NOT IN [3,2,1]", "false"},
		{"nullable_partial_overlap", "NullableInt64Field IN [3,2,1] AND NullableInt64Field NOT IN [2,4]", "NullableInt64Field IN [1,3]"},
		{
			"multiple_exclusions_and_other_field",
			"Int64Field IN [1,2,3,4,5] AND (NullableInt64Field NOT IN [1,5] AND Int64Field NOT IN [2,6]) AND Int64Field NOT IN [3,7] AND Int64Field != 4",
			"Int64Field IN [1,5] AND NullableInt64Field NOT IN [1,5]",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parser.ParseExpr(helper, tc.filter, nil)
			require.NoError(t, err)
			want, err := parser.ParseExpr(helper, tc.want, nil)
			require.NoError(t, err)
			require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
		})
	}
}

func TestRewriteAndInWithNotInTemplate(t *testing.T) {
	helper := buildSchemaHelperForRewriteNullableT(t)
	expr, err := parser.ParseExpr(helper, "Int64Field IN [1,2,3] AND Int64Field NOT IN {excluded}", map[string]*schemapb.TemplateValue{
		"excluded": {Val: &schemapb.TemplateValue_ArrayVal{ArrayVal: &schemapb.TemplateArrayValue{
			Data: &schemapb.TemplateArrayValue_LongData{LongData: &schemapb.LongArray{Data: []int64{5, 2, 2}}},
		}}},
	})
	require.NoError(t, err)
	want, err := parser.ParseExpr(helper, "Int64Field IN [1,3]", nil)
	require.NoError(t, err)
	require.True(t, proto.Equal(want, expr), "want %v, got %v", want, expr)
}

func TestRewriteIntegerExclusions(t *testing.T) {
	helper := buildSchemaHelperForRewriteNullableT(t)
	cases := []struct {
		name, filter, want string
	}{
		{"equal_retained", "Int64Field == 7 AND Int64Field NOT IN [9,8]", "Int64Field == 7"},
		{"single_in_excluded", "Int64Field IN [7] AND Int64Field NOT IN [9,7]", "false"},
		{"equal_with_not_equal", "Int64Field == 7 AND Int64Field != 8", "Int64Field == 7"},
		{"nullable_equal_retained", "NullableInt64Field == 7 AND NullableInt64Field NOT IN [9,8]", "NullableInt64Field == 7"},
		{"exclusions_union", "Int64Field NOT IN [2,1] AND Int64Field NOT IN [3,2]", "Int64Field NOT IN [1,2,3]"},
		{"union_with_not_equal", "Int64Field NOT IN [2,1] AND Int64Field != 3", "Int64Field NOT IN [1,2,3]"},
		{"in_restores_excluded_value", "Int64Field IN [1,2] OR Int64Field NOT IN [4,3,2]", "Int64Field NOT IN [3,4]"},
		{"equal_restores_excluded_value", "Int64Field == 2 OR Int64Field NOT IN [2,3]", "Int64Field != 3"},
		{"singleton_in_restores_excluded_value", "Int64Field IN [2] OR Int64Field NOT IN [2,3,4]", "Int64Field NOT IN [3,4]"},
		{"equal_and_in_restore_excluded_values", "NullableInt64Field == 2 OR NullableInt64Field IN [1,3] OR NullableInt64Field NOT IN [1,2,3,4]", "NullableInt64Field != 4"},
		{"equal_matches_singleton_exclusion", "Int64Field == 2 OR Int64Field NOT IN [2]", "true"},
		{"in_restores_single_value", "NullableInt64Field IN [1,2] OR NullableInt64Field NOT IN [2,3]", "NullableInt64Field != 3"},
		{"in_restores_all_values", "Int64Field IN [1,2,3] OR Int64Field NOT IN [3,2]", "true"},
		{"exclusions_intersection", "Int64Field NOT IN [3,2,1] OR Int64Field NOT IN [4,3,2]", "Int64Field NOT IN [2,3]"},
		{"exclusions_disjoint", "Int64Field NOT IN [1,2] OR Int64Field NOT IN [3,4]", "true"},
		{"intersect_before_subtract", "Int64Field NOT IN [1,2,3] OR Int64Field NOT IN [2,3,4] OR Int64Field IN [1,2]", "Int64Field != 3"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parser.ParseExpr(helper, tc.filter, nil)
			require.NoError(t, err)
			want, err := parser.ParseExpr(helper, tc.want, nil)
			require.NoError(t, err)
			require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
			require.True(t, proto.Equal(got, rewriter.RewriteExprWithConfig(proto.CloneOf(got), true)))
		})
	}
}

func TestRewriteVarCharExclusions(t *testing.T) {
	helper := buildSchemaHelperForRewriteNullableT(t)
	for _, tc := range []struct{ name, input, want string }{
		{"and_in_difference", `VarCharField IN ["z","b","a"] AND VarCharField NOT IN ["z","x","z"]`, `VarCharField IN ["a","b"]`},
		{"and_equal_retained", `VarCharField == "B" AND VarCharField NOT IN ["b","c"]`, `VarCharField == "B"`},
		{"and_equal_excluded", `VarCharField == "" AND VarCharField NOT IN ["a",""]`, "false"},
		{"and_union", `VarCharField NOT IN ["b","a"] AND VarCharField NOT IN ["c","b"]`, `VarCharField NOT IN ["a","b","c"]`},
		{"or_intersection", `VarCharField NOT IN ["c","b","a"] OR VarCharField NOT IN ["d","c","b"]`, `VarCharField NOT IN ["b","c"]`},
		{"or_intersect_then_subtract", `VarCharField NOT IN ["a","b","c"] OR VarCharField NOT IN ["b","c","d"] OR VarCharField IN ["a","b"]`, `VarCharField != "c"`},
		{"or_equal", `VarCharField == "b" OR VarCharField NOT IN ["b","c"]`, `VarCharField != "c"`},
		{"or_disjoint_exclusions", `VarCharField NOT IN ["a","b"] OR VarCharField NOT IN ["c","d"]`, "true"},
		{"nullable_and_difference", `NullableVarCharField IN ["a","b","d"] AND NullableVarCharField NOT IN ["b","c"]`, `NullableVarCharField IN ["a","d"]`},
		{"nullable_or_difference", `NullableVarCharField IN ["a","b"] OR NullableVarCharField NOT IN ["b","c"]`, `NullableVarCharField != "c"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parser.ParseExpr(helper, tc.input, nil)
			require.NoError(t, err)
			want, err := parser.ParseExpr(helper, tc.want, nil)
			require.NoError(t, err)
			require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
			require.True(t, proto.Equal(got, rewriter.RewriteExprWithConfig(proto.CloneOf(got), true)))
		})
	}
}

func TestRewritePreservesPartitionKeyPredicates(t *testing.T) {
	for _, tc := range []struct {
		dataType schemapb.DataType
		filters  []string
	}{
		{schemapb.DataType_Int64, []string{
			"pk == 10 AND pk == 20",
			"pk == 10 AND pk NOT IN [20,30]",
			"pk == 10 AND pk > 0",
			"pk == 10 OR pk > 10",
		}},
		{schemapb.DataType_VarChar, []string{
			`pk == "a" AND pk NOT IN ["b","c"]`,
			`pk == "b" AND pk > "a"`,
			`pk == "b" OR pk > "b"`,
		}},
	} {
		helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "pk", DataType: tc.dataType, IsPartitionKey: true},
		}})
		require.NoError(t, err)
		for _, filter := range tc.filters {
			t.Run(filter, func(t *testing.T) {
				input, err := parser.ParseExprTemplate(helper, filter, nil)
				require.NoError(t, err)
				want := rewriter.RewriteExprWithConfig(input, false).GetBinaryExpr()
				require.NotNil(t, want)
				got, err := parser.ParseExpr(helper, filter, nil)
				require.NoError(t, err)
				expr := got.GetBinaryExpr()
				require.NotNil(t, expr, "got %v", got)
				require.Equal(t, want.GetOp(), expr.GetOp())
				require.ElementsMatch(t, []string{want.GetLeft().String(), want.GetRight().String()},
					[]string{expr.GetLeft().String(), expr.GetRight().String()})
			})
		}
	}
}

func TestRewriteInWithNotInKeepsSeparatePredicates(t *testing.T) {
	helper := buildSchemaHelperForRewriteNullableT(t)
	var operands func(*planpb.Expr, planpb.BinaryExpr_BinaryOp) []string
	operands = func(expr *planpb.Expr, op planpb.BinaryExpr_BinaryOp) []string {
		if logical := expr.GetBinaryExpr(); logical != nil && logical.GetOp() == op {
			return append(operands(logical.GetLeft(), op), operands(logical.GetRight(), op)...)
		}
		return []string{expr.String()}
	}
	for _, filter := range []string{
		"NullableInt64Field IN [1,2,3] OR NullableInt64Field NOT IN [2,3]",
		"NullableInt64Field NOT IN [1,2] OR NullableInt64Field NOT IN [3,4]",
		"NullableInt64Field == 1 AND NullableInt64Field NOT IN [1,2]",
		"Int64Field IN [1,2] AND NullableInt64Field NOT IN [2,3]",
		"NullableInt64Field IN [1,2] AND NullableInt64Field NOT IN [1,2]",
		"NullableInt64Field IN [1,2] AND NullableInt64Field IN [3,4] AND NullableInt64Field NOT IN [1,3]",
		`NullableVarCharField IN ["a","b"] AND NullableVarCharField NOT IN ["b","a"]`,
		`NullableVarCharField NOT IN ["a","b"] OR NullableVarCharField NOT IN ["c","d"]`,
	} {
		t.Run(filter, func(t *testing.T) {
			input, err := parser.ParseExprTemplate(helper, filter, nil)
			require.NoError(t, err)
			want := rewriter.RewriteExprWithConfig(input, false)
			got, err := parser.ParseExpr(helper, filter, nil)
			require.NoError(t, err)
			op := want.GetBinaryExpr().GetOp()
			require.NotNil(t, got.GetBinaryExpr())
			require.Equal(t, op, got.GetBinaryExpr().GetOp())
			require.ElementsMatch(t, operands(want, op), operands(got, op))
		})
	}
}

func TestRewriteInNotEqualMixedJSONTypesStaySeparate(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 109, Name: "JSONField", DataType: schemapb.DataType_JSON},
	}})
	require.NoError(t, err)
	for _, op := range []string{"AND", "OR"} {
		filter := fmt.Sprintf(`JSONField["key"] IN [1,2] %s JSONField["key"] != "1"`, op)
		expr, err := parser.ParseExpr(helper, filter, nil)
		require.NoError(t, err)
		require.NotNil(t, expr.GetBinaryExpr(), filter)
		require.NotNil(t, findTermExpr(expr), filter)
		notEqual := findUnaryRangeExpr(expr, planpb.OpType_NotEqual)
		require.NotNil(t, notEqual, filter)
		require.IsType(t, &planpb.GenericValue_StringVal{}, notEqual.GetValue().GetVal())
		require.Equal(t, "1", notEqual.GetValue().GetStringVal())
		require.False(t, rewriter.IsAlwaysTrueExpr(expr), filter)
	}
}

func TestRewriteInNotEqualMissingArrayElementKeepsPredicate(t *testing.T) {
	helper := buildSchemaHelperWithArraysT(t)
	for _, field := range []string{"ArrayInt[0]", "NullableArrayInt[0]"} {
		for _, source := range []string{
			"%s IN [1,2] AND %s != 1 AND %s != 2",
			"%s IN [1,2] OR %s != 1",
		} {
			for _, negate := range []bool{false, true} {
				filter := strings.ReplaceAll(source, "%s", field)
				if negate {
					filter = "NOT (" + filter + ")"
				}
				expr, err := parser.ParseExpr(helper, filter, nil)
				require.NoError(t, err, filter)
				require.False(t, rewriter.IsAlwaysTrueExpr(expr), "missing elements prevent a valid constant: %s", filter)
				require.False(t, rewriter.IsAlwaysFalseExpr(expr), "missing elements prevent a valid constant: %s", filter)
				require.NotNil(t, findTermExpr(expr), "preserve element-level IN semantics: %s", filter)
			}
		}
	}
}

func TestRewriteInNotEqualFloat32KeepsNarrowingSemantics(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 110, Name: "Float32Field", DataType: schemapb.DataType_Float},
	}})
	require.NoError(t, err)
	for _, filter := range []string{
		`Float32Field IN [1.0,1.00000001] AND Float32Field != 1.0`,
		`Float32Field IN [1.00000001,2.00000001] OR Float32Field != 1.0`,
	} {
		// Segcore compares float32 values: distinct float64 literals above narrow
		// to the same value, so dropping one using float64 equality is unsafe.
		expr, err := parser.ParseExpr(helper, filter, nil)
		require.NoError(t, err)
		require.NotNil(t, expr.GetBinaryExpr(), filter)
		require.NotNil(t, findTermExpr(expr), filter)
		require.NotNil(t, findUnaryRangeExpr(expr, planpb.OpType_NotEqual), filter)
	}
}

func TestRewriteInNotEqualNaNAndReverseInKeepPredicates(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		column := &planpb.ColumnInfo{FieldId: 111, DataType: schemapb.DataType_Double}
		values := []*planpb.GenericValue{
			{Val: &planpb.GenericValue_FloatVal{FloatVal: 1}},
			{Val: &planpb.GenericValue_FloatVal{FloatVal: math.NaN()}},
		}
		if reverse {
			values[1] = &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: 2}}
		}
		for _, op := range []planpb.BinaryExpr_BinaryOp{planpb.BinaryExpr_LogicalAnd, planpb.BinaryExpr_LogicalOr} {
			term := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{
				ColumnInfo: column, Values: values, IsInField: reverse,
			}}}
			notEqual := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
				ColumnInfo: column, Op: planpb.OpType_NotEqual, Value: values[0],
			}}}
			expr := rewriter.RewriteExprWithConfig(&planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
				Left: term, Right: notEqual, Op: op,
			}}}, true)
			require.NotNil(t, expr.GetBinaryExpr(), "reverse=%t op=%v", reverse, op)
			require.NotNil(t, findTermExpr(expr))
			require.NotNil(t, findUnaryRangeExpr(expr, planpb.OpType_NotEqual))
		}
	}
}
