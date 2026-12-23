package tests

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func TestRewrite_OREquals_Merged_VarChar_TwoValues(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// Two equalities remain compact as membership.
	expr, err := parser.ParseExpr(helper, `VarCharField == "a" or VarCharField == "b"`, nil)
	require.NoError(t, err)
	term := expr.GetTermExpr()
	require.NotNil(t, term, "2 varchar OR-equals should merge to IN")
	require.Equal(t, 2, len(term.GetValues()))
}

func TestRewrite_OREquals_Merged_Int_TwoValues(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// Two equalities remain compact as membership.
	expr, err := parser.ParseExpr(helper, `Int64Field == 1 or Int64Field == 2`, nil)
	require.NoError(t, err)
	term := expr.GetTermExpr()
	require.NotNil(t, term, "2 int OR-equals should merge to IN")
	require.Equal(t, 2, len(term.GetValues()))
}

func TestRewrite_OREquals_Merged_Int_TenValues(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field == 1 or Int64Field == 2 or Int64Field == 3 or Int64Field == 4 or Int64Field == 5 or Int64Field == 6 or Int64Field == 7 or Int64Field == 8 or Int64Field == 9 or Int64Field == 10`, nil)
	require.NoError(t, err)
	column := edgeTestRangeColumn(schemapb.DataType_Int64)
	expected := edgeTestLogical(planpb.BinaryExpr_LogicalAnd, edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestIntValue(1)), edgeTestUnaryRange(column, planpb.OpType_LessEqual, edgeTestIntValue(10)))
	require.True(t, proto.Equal(expected, expr), "expected %s; got %s", expected, expr)
}

func TestRewrite_InKept_Int_SmallCount(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field in [1,2,3]`, nil)
	require.NoError(t, err)
	term := expr.GetTermExpr()
	require.NotNil(t, term, "int in with 3 values should stay as IN")
	require.Equal(t, 3, len(term.GetValues()))
}

func TestRewrite_InSingle_Int_BecomesEqual(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field in [5]`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure, "in [single] should become ==")
	require.Equal(t, planpb.OpType_Equal, ure.GetOp())
	require.Equal(t, int64(5), ure.GetValue().GetInt64Val())
}

func TestRewrite_InKept_Int_TenValues(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field in [1,2,3,4,5,6,7,8,9,10]`, nil)
	require.NoError(t, err)
	term := expr.GetTermExpr()
	require.NotNil(t, term, "int in with 10 values should stay as IN")
	require.Equal(t, 10, len(term.GetValues()))
}

func TestRewrite_NotInKept_Int_TwoValues(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field not in [4,3]`, nil)
	require.NoError(t, err)
	unary := expr.GetUnaryExpr()
	require.NotNil(t, unary, "not in should stay as NOT(IN)")
	require.Equal(t, planpb.UnaryExpr_Not, unary.GetOp())
	term := unary.GetChild().GetTermExpr()
	require.NotNil(t, term)
	require.Equal(t, 2, len(term.GetValues()))
}

func TestRewrite_NotInSingle_Int_BecomesNotEqual(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field not in [5]`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure, "not in [single] should become !=")
	require.Equal(t, planpb.OpType_NotEqual, ure.GetOp())
	require.Equal(t, int64(5), ure.GetValue().GetInt64Val())
}

func TestRewrite_NotInKept_Float_TwoValues(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// Float NOT IN also stays as NOT(IN)
	expr, err := parser.ParseExpr(helper, `FloatField not in [4.0,3.0]`, nil)
	require.NoError(t, err)
	unary := expr.GetUnaryExpr()
	require.NotNil(t, unary, "float not in should stay as NOT(IN)")
	require.Equal(t, planpb.UnaryExpr_Not, unary.GetOp())
	term := unary.GetChild().GetTermExpr()
	require.NotNil(t, term)
	require.Equal(t, 2, len(term.GetValues()))
}

func TestRewrite_Term_SortAndDedup_String(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// dedup + sort: 5 values with dups → 3 unique sorted
	expr, err := parser.ParseExpr(helper, `VarCharField in ["c","b","a","b","a"]`, nil)
	require.NoError(t, err)
	term := expr.GetTermExpr()
	require.NotNil(t, term)
	require.Equal(t, 3, len(term.GetValues()))
	require.Equal(t, "a", term.GetValues()[0].GetStringVal())
	require.Equal(t, "b", term.GetValues()[1].GetStringVal())
	require.Equal(t, "c", term.GetValues()[2].GetStringVal())
}

func TestRewrite_Term_SortAndDedup_Int(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// dedup + sort: 11 values with one dup → 10 unique sorted
	expr, err := parser.ParseExpr(helper, `Int64Field in [10,9,4,6,6,7,1,2,3,5,8]`, nil)
	require.NoError(t, err)
	term := expr.GetTermExpr()
	require.NotNil(t, term)
	require.Equal(t, 10, len(term.GetValues()))
}

func TestRewrite_BoolIn_BothValues_ToAlwaysTrue(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// BoolField in [true, false] covers all possible bool values → AlwaysTrueExpr
	expr, err := parser.ParseExpr(helper, `BoolField in [true,false,false,true]`, nil)
	require.NoError(t, err)
	require.True(t, isPlanTrue(expr),
		"bool IN [true, false] should be rewritten to AlwaysTrueExpr")
}

func TestRewrite_Bool_In_SingleTrue_ToEqual(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `BoolField in [true]`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure, "bool IN [true] should be rewritten to == true")
	require.Equal(t, planpb.OpType_Equal, ure.GetOp())
	require.Equal(t, true, ure.GetValue().GetBoolVal())
}

func TestRewrite_Bool_In_SingleFalse_ToEqual(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `BoolField in [false]`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure, "bool IN [false] should be rewritten to == false")
	require.Equal(t, planpb.OpType_Equal, ure.GetOp())
	require.Equal(t, false, ure.GetValue().GetBoolVal())
}

func TestRewrite_Bool_In_DedupedSingleTrue_ToEqual(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// After dedup, [true, true] becomes [true] → == true
	expr, err := parser.ParseExpr(helper, `BoolField in [true, true]`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure, "bool IN [true, true] should dedup then rewrite to == true")
	require.Equal(t, planpb.OpType_Equal, ure.GetOp())
	require.Equal(t, true, ure.GetValue().GetBoolVal())
}

func TestRewrite_Bool_In_TrueFalse_Nullable_KeepsTerm(t *testing.T) {
	// Keep the original comparison for nullable bool. It is equivalent to IS NOT NULL
	// as a final filter, but not under NOT because NULL must stay unknown.
	helper := buildSchemaHelperForRewriteNullableT(t)
	expr, err := parser.ParseExpr(helper, `NullableBoolField in [true,false]`, nil)
	require.NoError(t, err)
	require.NotNil(t, expr.GetTermExpr(), "nullable bool IN [true, false] should remain a TermExpr")
}

func TestRewrite_Bool_In_SingleTrue_Nullable_ToEqual(t *testing.T) {
	// For nullable bool, in [true] should still become == true
	helper := buildSchemaHelperForRewriteNullableT(t)
	expr, err := parser.ParseExpr(helper, `NullableBoolField in [true]`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure, "nullable bool IN [true] should be rewritten to == true")
	require.Equal(t, planpb.OpType_Equal, ure.GetOp())
	require.Equal(t, true, ure.GetValue().GetBoolVal())
}

func TestRewrite_Bool_NotIn_TrueFalse_ToAlwaysFalse(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// not in [true, false] on non-nullable → nothing can match → AlwaysFalse
	expr, err := parser.ParseExpr(helper, `BoolField not in [true,false]`, nil)
	require.NoError(t, err)
	require.True(t, isPlanFalse(expr),
		"bool NOT IN [true, false] should be rewritten to AlwaysFalseExpr")
}

func TestRewrite_Bool_NotIn_TrueFalse_Nullable_KeepsNotTerm(t *testing.T) {
	helper := buildSchemaHelperForRewriteNullableT(t)
	// Keep NOT(IN) so NULL remains unknown rather than becoming a matching IS NULL.
	expr, err := parser.ParseExpr(helper, `NullableBoolField not in [true,false]`, nil)
	require.NoError(t, err)
	unary := expr.GetUnaryExpr()
	require.NotNil(t, unary, "nullable bool NOT IN [true, false] should remain NOT(TermExpr)")
	require.Equal(t, planpb.UnaryExpr_Not, unary.GetOp())
	require.NotNil(t, unary.GetChild().GetTermExpr())
}

func TestRewrite_Bool_NotIn_SingleTrue_ToNotEqual(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// not in [true] → != true
	expr, err := parser.ParseExpr(helper, `BoolField not in [true]`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure, "bool NOT IN [true] should be rewritten to != true")
	require.Equal(t, planpb.OpType_NotEqual, ure.GetOp())
	require.Equal(t, true, ure.GetValue().GetBoolVal())
}

func TestRewrite_Bool_NotIn_SingleFalse_ToNotEqual(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// not in [false] → != false
	expr, err := parser.ParseExpr(helper, `BoolField not in [false]`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure, "bool NOT IN [false] should be rewritten to != false")
	require.Equal(t, planpb.OpType_NotEqual, ure.GetOp())
	require.Equal(t, false, ure.GetValue().GetBoolVal())
}

func TestRewrite_Bool_ArrayIndex_In_TrueFalse_KeepsTerm(t *testing.T) {
	helper := buildSchemaHelperWithArraysT(t)

	expr, err := parser.ParseExpr(helper, `ArrayBool[0] in [true,false]`, nil)
	require.NoError(t, err)
	require.NotNil(t, expr.GetTermExpr(), "indexed array bool IN may be false when the index is absent")
}

func TestRewrite_Bool_ArrayIndex_NotIn_TrueFalse_KeepsNotTerm(t *testing.T) {
	helper := buildSchemaHelperWithArraysT(t)

	expr, err := parser.ParseExpr(helper, `ArrayBool[0] not in [true,false]`, nil)
	require.NoError(t, err)
	unary := expr.GetUnaryExpr()
	require.NotNil(t, unary)
	require.Equal(t, planpb.UnaryExpr_Not, unary.GetOp())
	require.NotNil(t, unary.GetChild().GetTermExpr(), "indexed array bool NOT IN must not become a valid constant")
}

func TestRewrite_ArrayIndex_NotInSingle_KeepsNotTerm(t *testing.T) {
	helper := buildSchemaHelperWithArraysT(t)

	expr, err := parser.ParseExpr(helper, `ArrayInt[0] not in [1]`, nil)
	require.NoError(t, err)
	unary := expr.GetUnaryExpr()
	require.NotNil(t, unary)
	require.Equal(t, planpb.UnaryExpr_Not, unary.GetOp())
	require.NotNil(t, unary.GetChild().GetTermExpr(), "indexed array NOT(IN) is not equivalent to indexed !=")
}

func TestRewrite_ArrayIndex_NotEqualComplement_KeepsNotEqual(t *testing.T) {
	helper := buildSchemaHelperWithArraysT(t)

	expr, err := parser.ParseExpr(helper, `not (ArrayInt[0] == 1)`, nil)
	require.NoError(t, err)
	unary := expr.GetUnaryExpr()
	require.NotNil(t, unary)
	require.Equal(t, planpb.UnaryExpr_Not, unary.GetOp())
	ure := unary.GetChild().GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_Equal, ure.GetOp())
}

func TestRewrite_Flatten_Then_OR_ToIN(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// nested OR-equals should flatten and merge to IN
	expr, err := parser.ParseExpr(helper, `VarCharField == "a" or (VarCharField == "b" or VarCharField == "c") or VarCharField == "d"`, nil)
	require.NoError(t, err)
	term := expr.GetTermExpr()
	require.NotNil(t, term, "nested OR-equals should flatten and merge to IN")
	require.Equal(t, 4, len(term.GetValues()))
	got := []string{
		term.GetValues()[0].GetStringVal(),
		term.GetValues()[1].GetStringVal(),
		term.GetValues()[2].GetStringVal(),
		term.GetValues()[3].GetStringVal(),
	}
	require.ElementsMatch(t, []string{"a", "b", "c", "d"}, got)
}

func TestRewrite_And_In_And_Equal_VInSet_ReducesToEqual(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field in [1,2,3,4,5,6,7,8,9,10] and Int64Field == 3`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_Equal, ure.GetOp())
	require.Equal(t, int64(3), ure.GetValue().GetInt64Val())
}

func TestRewrite_And_In_And_Equal_VNotInSet_False(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field in [1,2,3,4,5,6,7,8,9,10] and Int64Field == 20`, nil)
	require.NoError(t, err)
	require.True(t, isPlanFalse(expr))
}

func TestRewrite_Or_In_Or_Equal_Union(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field in [1,2,3,4,5,6,7,8,9,10] or Int64Field == 20`, nil)
	require.NoError(t, err)
	column := edgeTestRangeColumn(schemapb.DataType_Int64)
	expected := edgeTestLogical(planpb.BinaryExpr_LogicalOr, edgeTestLogical(planpb.BinaryExpr_LogicalAnd, edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestIntValue(1)), edgeTestUnaryRange(column, planpb.OpType_LessEqual, edgeTestIntValue(10))), edgeTestUnaryRange(column, planpb.OpType_Equal, edgeTestIntValue(20)))
	require.True(t, proto.Equal(expected, expr), "expected %s; got %s", expected, expr)
}

func TestRewrite_And_In_With_Range_Filter(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field in [1,2,3,4,5,6,7,8,9,10] and Int64Field > 8`, nil)
	require.NoError(t, err)
	term := expr.GetTermExpr()
	require.NotNil(t, term)
	require.Equal(t, 2, len(term.GetValues()))
	require.Equal(t, int64(9), term.GetValues()[0].GetInt64Val())
	require.Equal(t, int64(10), term.GetValues()[1].GetInt64Val())
}

func TestRewrite_Or_In_Union(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field in [1,2,3,4,5,6,7,8,9,10] or Int64Field in [10,11,12,13,14,15,16,17,18,19]`, nil)
	require.NoError(t, err)
	column := edgeTestRangeColumn(schemapb.DataType_Int64)
	expected := edgeTestLogical(planpb.BinaryExpr_LogicalAnd, edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestIntValue(1)), edgeTestUnaryRange(column, planpb.OpType_LessEqual, edgeTestIntValue(19)))
	require.True(t, proto.Equal(expected, expr), "expected %s; got %s", expected, expr)
}

func TestRewrite_And_In_Intersection(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field in [1,2,3,4,5,6,7,8,9,10] and Int64Field in [5,6,7,8,9,10,11,12,13,14]`, nil)
	require.NoError(t, err)
	column := edgeTestRangeColumn(schemapb.DataType_Int64)
	expected := edgeTestLogical(planpb.BinaryExpr_LogicalAnd, edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestIntValue(5)), edgeTestUnaryRange(column, planpb.OpType_LessEqual, edgeTestIntValue(10)))
	require.True(t, proto.Equal(expected, expr), "expected %s; got %s", expected, expr)
}

func TestRewrite_And_In_IntersectionScalarKinds(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)

	stringExpr, err := parser.ParseExpr(helper, `VarCharField in ["c","a","b","b"] and VarCharField in ["d","b","a"]`, nil)
	require.NoError(t, err)
	stringTerm := stringExpr.GetTermExpr()
	require.NotNil(t, stringTerm)
	require.Equal(t, []string{"a", "b"}, []string{
		stringTerm.GetValues()[0].GetStringVal(), stringTerm.GetValues()[1].GetStringVal(),
	})

	floatExpr, err := parser.ParseExpr(helper, `FloatField in [3.5,1.5,2.5,2.5] and FloatField in [4.5,3.5,2.5]`, nil)
	require.NoError(t, err)
	floatTerm := floatExpr.GetTermExpr()
	require.NotNil(t, floatTerm)
	require.Equal(t, []float64{2.5, 3.5}, []float64{
		floatTerm.GetValues()[0].GetFloatVal(), floatTerm.GetValues()[1].GetFloatVal(),
	})

	threeExpr, err := parser.ParseExpr(helper, `Int64Field in [1,2,3,4] and Int64Field in [2,3,4,5] and Int64Field in [3,4,6]`, nil)
	require.NoError(t, err)
	threeTerm := threeExpr.GetTermExpr()
	require.NotNil(t, threeTerm)
	require.Equal(t, []int64{3, 4}, []int64{
		threeTerm.GetValues()[0].GetInt64Val(), threeTerm.GetValues()[1].GetInt64Val(),
	})
}

func TestRewrite_And_In_Intersection_Empty_ToFalse(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field in [1,2,3,4,5,6,7,8,9,10] and Int64Field in [11,12,13,14,15,16,17,18,19,20]`, nil)
	require.NoError(t, err)
	require.True(t, isPlanFalse(expr))
}

func TestRewrite_And_In_And_NotEqual_RemovesExcludedValue(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field in [1,2,3,4,5,6,7,8,9,10] and Int64Field != 5`, nil)
	require.NoError(t, err)
	column := edgeTestRangeColumn(schemapb.DataType_Int64)
	expected := edgeTestLogical(planpb.BinaryExpr_LogicalOr, edgeTestLogical(planpb.BinaryExpr_LogicalAnd, edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestIntValue(1)), edgeTestUnaryRange(column, planpb.OpType_LessEqual, edgeTestIntValue(4))), edgeTestLogical(planpb.BinaryExpr_LogicalAnd, edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestIntValue(6)), edgeTestUnaryRange(column, planpb.OpType_LessEqual, edgeTestIntValue(10))))
	require.True(t, proto.Equal(expected, expr), "expected %s; got %s", expected, expr)
}

func TestRewrite_And_In_And_NotEquals_AllExcluded_ToFalse(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field in [1,2,3,4,5,6,7,8,9,10] and Int64Field != 1 and Int64Field != 2 and Int64Field != 3 and Int64Field != 4 and Int64Field != 5 and Int64Field != 6 and Int64Field != 7 and Int64Field != 8 and Int64Field != 9 and Int64Field != 10`, nil)
	require.NoError(t, err)
	require.True(t, isPlanFalse(expr))
}

func TestRewrite_Or_In_Or_NotEqual_VInSet_ToTrue(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field in [1,2,3,4,5,6,7,8,9,10] or Int64Field != 5`, nil)
	require.NoError(t, err)
	require.True(t, isPlanTrue(expr))
}

func TestRewrite_Or_In_Or_NotEqual_VarChar_ToTrue(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `VarCharField in ["", "a", "b"] or VarCharField != ""`, nil)
	require.NoError(t, err)
	require.True(t, isPlanTrue(expr))
}

func TestRewrite_Or_In_Or_NotEqual_Nullable_KeepsOriginalPredicate(t *testing.T) {
	helper := buildSchemaHelperForRewriteNullableT(t)

	for _, exprStr := range []string{
		`NullableInt64Field in [1, 2] or NullableInt64Field != 1`,
		`NullableVarCharField in ["", "a", "b"] or NullableVarCharField != ""`,
	} {
		expr, err := parser.ParseExpr(helper, exprStr, nil)
		require.NoError(t, err)
		require.NotNil(t, expr.GetBinaryExpr(), "nullable OR(IN, !=) should keep OR predicate shape: %s", exprStr)
		require.NotNil(t, findTermExpr(expr), "nullable OR(IN, !=) should keep IN term: %s", exprStr)
		require.NotNil(t, findUnaryRangeExpr(expr, planpb.OpType_NotEqual), "nullable OR(IN, !=) should keep != predicate: %s", exprStr)
	}
}

func TestRewrite_Or_In_Or_NotEqual_Nullable_MissDropsRedundantIn(t *testing.T) {
	helper := buildSchemaHelperForRewriteNullableT(t)
	for _, filter := range []string{
		`NullableInt64Field in [1,2] or NullableInt64Field != 3`,
		`NullableVarCharField in ["a","b"] or NullableVarCharField != "c"`,
	} {
		expr, err := parser.ParseExpr(helper, filter, nil)
		require.NoError(t, err, filter)
		notEqual := expr.GetUnaryRangeExpr()
		require.NotNil(t, notEqual, "removing a redundant IN must preserve NULL semantics: %s", filter)
		require.Equal(t, planpb.OpType_NotEqual, notEqual.GetOp())
		require.True(t, notEqual.GetColumnInfo().GetNullable())
	}
}

func TestRewrite_Or_In_Or_NotEqual_ArrayIndex_KeepsOriginalPredicate(t *testing.T) {
	helper := buildSchemaHelperWithArraysT(t)

	expr, err := parser.ParseExpr(helper, `ArrayInt[0] in [1, 2] or ArrayInt[0] != 1`, nil)
	require.NoError(t, err)
	require.NotNil(t, expr.GetBinaryExpr())
}

func TestRewrite_And_NotEquals_ArrayIndex_KeepsPredicates(t *testing.T) {
	helper := buildSchemaHelperWithArraysT(t)

	expr, err := parser.ParseExpr(helper, `ArrayInt[0] != 1 and ArrayInt[0] != 2`, nil)
	require.NoError(t, err)
	require.NotNil(t, expr.GetBinaryExpr(), "indexed array != chain must not become NOT(IN)")
	require.NotNil(t, findUnaryRangeExpr(expr, planpb.OpType_NotEqual))
}

func TestRewrite_NullableArrayIndex_ContradictionsKeepPredicate(t *testing.T) {
	helper := buildSchemaHelperWithArraysT(t)

	for _, exprStr := range []string{
		`NullableArrayInt[0] in [1] and NullableArrayInt[0] == 2`,
		`not (NullableArrayInt[0] in [1] and NullableArrayInt[0] == 2)`,
	} {
		expr, err := parser.ParseExpr(helper, exprStr, nil)
		require.NoError(t, err, exprStr)
		require.NotNil(t, expr, exprStr)
		require.False(t, isPlanFalse(expr), "nullable indexed array must not fold to valid false: %s", exprStr)
		require.False(t, isPlanTrue(expr), "nullable indexed array under NOT must not fold to valid true: %s", exprStr)
	}
}

func TestRewrite_ArrayIndex_ContradictionsKeepPredicate(t *testing.T) {
	helper := buildSchemaHelperWithArraysT(t)

	for _, exprStr := range []string{
		`ArrayInt[0] in [1] and ArrayInt[0] == 2`,
		`not (ArrayInt[0] in [1] and ArrayInt[0] == 2)`,
	} {
		expr, err := parser.ParseExpr(helper, exprStr, nil)
		require.NoError(t, err, exprStr)
		require.NotNil(t, expr, exprStr)
		require.False(t, isPlanFalse(expr), "indexed array must not fold to valid false when the index can be out of range: %s", exprStr)
		require.False(t, isPlanTrue(expr), "indexed array under NOT must not fold to valid true when the index can be out of range: %s", exprStr)
	}
}

func TestRewrite_StructArrayIndex_ContradictionsKeepPredicate(t *testing.T) {
	helper := buildSchemaHelperWithStructArrayT(t)

	for _, exprStr := range []string{
		`struct_array[0][sub_int] in [1] and struct_array[0][sub_int] == 2`,
		`not (struct_array[0][sub_int] in [1] and struct_array[0][sub_int] == 2)`,
	} {
		expr, err := parser.ParseExpr(helper, exprStr, nil)
		require.NoError(t, err, exprStr)
		require.NotNil(t, expr, exprStr)
		require.False(t, isPlanFalse(expr), "indexed struct array must not fold to valid false when the element can be missing: %s", exprStr)
		require.False(t, isPlanTrue(expr), "indexed struct array under NOT must not fold to valid true when the element can be missing: %s", exprStr)
	}
}

func TestRewrite_Or_In_Or_NotEqual_Nullable_NotDoesNotBecomeIsNull(t *testing.T) {
	helper := buildSchemaHelperForRewriteNullableT(t)

	expr, err := parser.ParseExpr(helper, `not (NullableInt64Field in [1, 2] or NullableInt64Field != 1)`, nil)
	require.NoError(t, err)
	unary := expr.GetUnaryExpr()
	require.NotNil(t, unary)
	require.NotNil(t, unary.GetChild().GetBinaryExpr())
}

func TestRewrite_NullableContradictions_UnderNot_DoNotBecomeAlwaysTrue(t *testing.T) {
	helper := buildSchemaHelperForRewriteNullableT(t)

	for _, exprStr := range []string{
		`not (NullableInt64Field in [1] and NullableInt64Field == 2)`,
		`not (NullableInt64Field in [1] and NullableInt64Field in [2])`,
		`not (NullableInt64Field in [1] and NullableInt64Field != 1)`,
		`not (NullableInt64Field in [1] and NullableInt64Field > 2)`,
	} {
		expr, err := parser.ParseExpr(helper, exprStr, nil)
		require.NoError(t, err, exprStr)
		require.NotNil(t, expr.GetUnaryExpr(), "nullable contradiction under NOT should remain negated: %s", exprStr)
	}
}

func TestRewrite_Or_In_Or_NotEqual_VNotInSet_DropsRedundantIn(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field in [1,2,3,4,5,6,7,8,9,10] or Int64Field != 20`, nil)
	require.NoError(t, err)
	notEqual := expr.GetUnaryRangeExpr()
	require.NotNil(t, notEqual)
	require.Equal(t, planpb.OpType_NotEqual, notEqual.GetOp())
	require.Equal(t, int64(20), notEqual.GetValue().GetInt64Val())
}

func TestRewrite_Or_EqualsMergeToInThenDropRedundantIn(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field == 1 or Int64Field == 2 or Int64Field != 3`, nil)
	require.NoError(t, err)
	notEqual := expr.GetUnaryRangeExpr()
	require.NotNil(t, notEqual)
	require.Equal(t, planpb.OpType_NotEqual, notEqual.GetOp())
	require.Equal(t, int64(3), notEqual.GetValue().GetInt64Val())
}

func TestRewrite_And_Range_And_Equal_NonContradiction(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field > 10 and Int64Field == 15`, nil)
	require.NoError(t, err)
	ue := expr.GetUnaryRangeExpr()
	require.NotNil(t, ue, "equality inside the range must narrow to x == 15")
	require.Equal(t, planpb.OpType_Equal, ue.GetOp())
	require.Equal(t, int64(15), ue.GetValue().GetInt64Val())
}

// Contradictory equalities on the same VARCHAR column fold to false once the
// column is typed as genuinely unbounded (absent max_length), matching the
// integer behavior.
func TestRewrite_And_Equal_String_Contradiction(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `VarCharField == "apple" and VarCharField == "banana"`, nil)
	require.NoError(t, err)
	want := preparedPlan(t, helper, "false")
	require.True(t, proto.Equal(want, expr), "contradictory equalities must fold to false")
}
