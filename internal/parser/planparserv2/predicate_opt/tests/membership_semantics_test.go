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
	pt "github.com/milvus-io/milvus/internal/parser/planparserv2/internal/predicatetest"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/normalization"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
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
			return 1
		}
		bound := node.UnaryRangeExpr.GetValue().GetInt64Val()
		matched := false
		switch node.UnaryRangeExpr.GetOp() {
		case planpb.OpType_Equal:
			matched = *value == bound
		case planpb.OpType_NotEqual:
			matched = *value != bound
		case planpb.OpType_LessThan:
			matched = *value < bound
		case planpb.OpType_LessEqual:
			matched = *value <= bound
		case planpb.OpType_GreaterThan:
			matched = *value > bound
		case planpb.OpType_GreaterEqual:
			matched = *value >= bound
		default:
			t.Fatalf("unexpected comparison: %v", node.UnaryRangeExpr.GetOp())
		}
		return truth(matched)
	default:
		t.Fatalf("unexpected executable predicate: %T", node)
		return 0
	}
}

func TestRewriteInNotEqualThreeValuedSemantics(t *testing.T) {
	cases := pt.ExclusionCases()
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
				t.Run(fmt.Sprintf("%s/nullable=%t/not=%t", tc.Name, nullable, negate), func(t *testing.T) {
					// Substitute each source operand without building expectations from the plan.
					filter := strings.ReplaceAll(tc.Filter, "%s", fieldName)
					if negate {
						filter = "NOT (" + filter + ")"
					}
					expr, err := parser.ParseExpr(helper, filter, nil)
					require.NoError(t, err)
					for x := int64(0); x <= 5; x++ {
						want := 0
						if tc.Matches(x) {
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
	pt.Switches(t)(true, true)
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
			want := preparedPlan(t, helper, tc.want)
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
	want := preparedPlan(t, helper, "Int64Field IN [1,3]")
	require.True(t, proto.Equal(want, expr), "want %v, got %v", want, expr)
}

func TestRewriteIntegerExclusions(t *testing.T) {
	pt.Switches(t)(true, true)
	helper := buildSchemaHelperForRewriteNullableT(t)
	cases := []struct {
		name, filter, want string
	}{
		{"equal_retained", "Int64Field == 7 AND Int64Field NOT IN [9,8]", "Int64Field == 7"},
		{"single_in_excluded", "Int64Field IN [7] AND Int64Field NOT IN [9,7]", "false"},
		{"equal_with_not_equal", "Int64Field == 7 AND Int64Field != 8", "Int64Field == 7"},
		{"nullable_equal_retained", "NullableInt64Field == 7 AND NullableInt64Field NOT IN [9,8]", "NullableInt64Field == 7"},
		{"exclusions_union", "Int64Field NOT IN [2,1] AND Int64Field NOT IN [3,2]", "Int64Field <= 0 OR Int64Field >= 4"},
		{"union_with_not_equal", "Int64Field NOT IN [2,1] AND Int64Field != 3", "Int64Field <= 0 OR Int64Field >= 4"},
		{"in_restores_excluded_value", "Int64Field IN [1,2] OR Int64Field NOT IN [4,3,2]", "Int64Field <= 2 OR Int64Field >= 5"},
		{"equal_restores_excluded_value", "Int64Field == 2 OR Int64Field NOT IN [2,3]", "Int64Field != 3"},
		{"singleton_in_restores_excluded_value", "Int64Field IN [2] OR Int64Field NOT IN [2,3,4]", "Int64Field <= 2 OR Int64Field >= 5"},
		{"equal_and_in_restore_excluded_values", "NullableInt64Field == 2 OR NullableInt64Field IN [1,3] OR NullableInt64Field NOT IN [1,2,3,4]", "NullableInt64Field != 4"},
		{"equal_matches_singleton_exclusion", "Int64Field == 2 OR Int64Field NOT IN [2]", "true"},
		{"in_restores_single_value", "NullableInt64Field IN [1,2] OR NullableInt64Field NOT IN [2,3]", "NullableInt64Field != 3"},
		{"in_restores_all_values", "Int64Field IN [1,2,3] OR Int64Field NOT IN [3,2]", "true"},
		{"exclusions_intersection", "Int64Field NOT IN [3,2,1] OR Int64Field NOT IN [4,3,2]", "Int64Field <= 1 OR Int64Field >= 4"},
		{"exclusions_disjoint", "Int64Field NOT IN [1,2] OR Int64Field NOT IN [3,4]", "true"},
		{"intersect_before_subtract", "Int64Field NOT IN [1,2,3] OR Int64Field NOT IN [2,3,4] OR Int64Field IN [1,2]", "Int64Field != 3"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parser.ParseExpr(helper, tc.filter, nil)
			require.NoError(t, err)
			want := preparedPlan(t, helper, tc.want)
			require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
			require.True(t, proto.Equal(got, optimizeChecked(t, got, helper)))
		})
	}
}

func TestRewriteVarCharExclusions(t *testing.T) {
	pt.Switches(t)(true, true)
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
			want := preparedPlan(t, helper, tc.want)
			require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
			require.True(t, proto.Equal(got, optimizeChecked(t, got, helper)))
		})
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
			// Compare against typed export without rewrites: it orders string
			// candidates even though native normalization preserves their order.
			want, err := orchestration.RoundTrip(input, helper, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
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
		require.NotNil(t, expr)
		require.False(t, isPlanTrue(expr), filter)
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
				require.NotNil(t, expr)
				require.False(t, isPlanTrue(expr), "missing elements prevent a valid constant: %s", filter)
				require.NotNil(t, expr)
				require.False(t, isPlanFalse(expr), "missing elements prevent a valid constant: %s", filter)
				require.NotNil(t, findTermExpr(expr), "preserve element-level IN semantics: %s", filter)
			}
		}
	}
}

func TestRewriteInNotEqualFloat32KeepsNarrowingSemantics(t *testing.T) {
	configure := pt.Switches(t)
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 110, Name: "Float32Field", DataType: schemapb.DataType_Float},
	}})
	require.NoError(t, err)
	for _, tc := range []struct {
		filter, want string
	}{
		{`Float32Field IN [1.0,1.00000001] AND Float32Field != 1.0`, "false"},
		{`Float32Field IN [1.00000001,2.00000001] OR Float32Field != 1.0`, "true"},
	} {
		// Segcore compares float32 values: distinct float64 literals above narrow
		// to the same value. The legacy rules must not compare them as float64.
		configure(true, false)
		expr, err := parser.ParseExpr(helper, tc.filter, nil)
		require.NoError(t, err)
		require.NotNil(t, expr.GetBinaryExpr(), tc.filter)
		require.NotNil(t, findTermExpr(expr), tc.filter)
		require.NotNil(t, findUnaryRangeExpr(expr, planpb.OpType_NotEqual), tc.filter)
		want := parseRaw(t, helper, tc.want)
		configure(true, true)
		optimized, err := parser.ParseExpr(helper, tc.filter, nil)
		require.NoError(t, err)
		require.True(t, proto.Equal(want, optimized), "%s: want %v, got %v", tc.filter, want, optimized)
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
			source := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
				Left: term, Right: notEqual, Op: op,
			}}}
			schema := rangeUnionSchema(t, column)
			require.True(t, proto.Equal(source, normalization.Normalize(proto.CloneOf(source))))
			if reverse {
				requireRefusal(t, source, schema, "import")
				continue
			}
			expr := optimizeChecked(t, source, schema)
			if op == planpb.BinaryExpr_LogicalAnd {
				require.True(t, isPlanFalse(expr), "got %v", expr)
			} else {
				require.True(t, isPlanTrue(expr), "got %v", expr)
			}
		}
	}
}
