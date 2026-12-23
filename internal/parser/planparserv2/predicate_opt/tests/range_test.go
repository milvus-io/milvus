package tests

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	pt "github.com/milvus-io/milvus/internal/parser/planparserv2/internal/predicatetest"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestRewriteIntegerEqualityAndRange(t *testing.T) {
	pt.Switches(t)(true, true)
	helper := buildSchemaHelperForRewriteNullableT(t)
	for _, tc := range []struct {
		name, filter, want string
	}{
		{"satisfies_lower_bound", "Int64Field == 7 AND Int64Field > 3", "Int64Field == 7"},
		{"violates_lower_bound", "Int64Field > 10 AND Int64Field == 7", "false"},
		{"satisfies_inclusive_upper", "Int64Field <= 7 AND Int64Field == 7", "Int64Field == 7"},
		{"violates_exclusive_upper", "Int64Field == 7 AND Int64Field < 7", "false"},
		{"inside_interval", "3 < Int64Field <= 7 AND Int64Field == 7", "Int64Field == 7"},
		{"outside_interval", "Int64Field == 7 AND 3 < Int64Field < 7", "false"},
		{"singleton_in_and_bounds", "Int64Field IN [7] AND Int64Field > 3 AND Int64Field < 10", "Int64Field == 7"},
		{"conflicting_equalities", "Int64Field == 7 AND Int64Field == 8", "false"},
		{"three_equalities", "Int64Field == 7 AND Int64Field == 8 AND Int64Field == 9", "false"},
		{"nullable_compatible", "NullableInt64Field == 7 AND NullableInt64Field >= 7", "NullableInt64Field == 7"},
		{"other_field", "Int64Field == 7 AND NullableInt64Field < 7 AND Int64Field > 3", "Int64Field == 7 AND NullableInt64Field < 7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parser.ParseExpr(helper, tc.filter, nil)
			require.NoError(t, err)
			want := preparedPlan(t, helper, tc.want)
			require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
		})
	}
}

func TestRewrite_Range_AND_Strengthen(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field > 10 and Int64Field > 20`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_GreaterThan, ure.GetOp())
	require.Equal(t, int64(20), ure.GetValue().GetInt64Val())
}

func TestRewrite_Range_AND_Strengthen_Upper(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field < 50 and Int64Field < 60`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_LessThan, ure.GetOp())
	require.Equal(t, int64(50), ure.GetValue().GetInt64Val())
}

func TestRewrite_Range_AND_EquivalentBounds(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// a ≥ x AND a > x → a > x
	expr, err := parser.ParseExpr(helper, `Int64Field >= 10 and Int64Field > 10`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_GreaterThan, ure.GetOp())
	require.Equal(t, int64(10), ure.GetValue().GetInt64Val())
	// a ≤ y AND a < y → a < y
	expr, err = parser.ParseExpr(helper, `Int64Field <= 10 and Int64Field < 10`, nil)
	require.NoError(t, err)
	ure = expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_LessThan, ure.GetOp())
	require.Equal(t, int64(10), ure.GetValue().GetInt64Val())
}

func TestRewrite_Range_OR_Weaken(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field > 10 or Int64Field > 20`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_GreaterEqual, ure.GetOp())
	require.Equal(t, int64(11), ure.GetValue().GetInt64Val())
}

func TestRewrite_Range_OR_Weaken_Upper(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field < 10 or Int64Field < 20`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_LessEqual, ure.GetOp())
	require.Equal(t, int64(19), ure.GetValue().GetInt64Val())
}

func TestRewrite_Range_OR_EquivalentBounds(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// a ≥ x OR a > x → a ≥ x
	expr, err := parser.ParseExpr(helper, `Int64Field >= 10 or Int64Field > 10`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_GreaterEqual, ure.GetOp())
	require.Equal(t, int64(10), ure.GetValue().GetInt64Val())
	// a ≤ y OR a < y → a ≤ y
	expr, err = parser.ParseExpr(helper, `Int64Field <= 10 or Int64Field < 10`, nil)
	require.NoError(t, err)
	ure = expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_LessEqual, ure.GetOp())
	require.Equal(t, int64(10), ure.GetValue().GetInt64Val())
}

func TestRewrite_Range_AND_PairedBounds(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field > 10 and Int64Field < 50`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterThan, kind: boundInt, intV: 10},
		&unaryBound{op: planpb.OpType_LessThan, kind: boundInt, intV: 50})
}

func TestRewrite_Range_AND_PairedBounds_Inclusive(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field >= 10 and Int64Field <= 50`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterEqual, kind: boundInt, intV: 10},
		&unaryBound{op: planpb.OpType_LessEqual, kind: boundInt, intV: 50})
}

func TestRewrite_Range_OR_MixedDirection_NoMerge(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `Int64Field > 10 or Int64Field < 5`, nil)
	require.NoError(t, err)
	be := expr.GetBinaryExpr()
	require.NotNil(t, be)
	require.Equal(t, planpb.BinaryExpr_LogicalOr, be.GetOp())
	require.NotNil(t, be.GetLeft().GetUnaryRangeExpr())
	require.NotNil(t, be.GetRight().GetUnaryRangeExpr())
}

// Edge cases for Float/Double columns: allow mixing int and float literals.
func TestRewrite_Range_AND_Strengthen_Float_Mixed(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `FloatField > 10 and FloatField > 15.0`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_GreaterThan, ure.GetOp())
	require.InDelta(t, 15.0, ure.GetValue().GetFloatVal(), 1e-9)
}

func TestRewrite_Range_AND_PairedBounds_Float_Mixed(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `FloatField > 10 and FloatField < 20.5`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterThan, kind: boundFloat, fV: 10.0},
		&unaryBound{op: planpb.OpType_LessThan, kind: boundFloat, fV: 20.5})
}

func TestRewrite_Range_OR_Weaken_Float_Mixed(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `FloatField > 10 or FloatField > 20.5`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_GreaterThan, ure.GetOp())
	// weakest lower is 10; value may be encoded as int or float
	switch ure.GetValue().GetVal().(type) {
	case *planpb.GenericValue_Int64Val:
		require.Equal(t, int64(10), ure.GetValue().GetInt64Val())
	case *planpb.GenericValue_FloatVal:
		require.InDelta(t, 10.0, ure.GetValue().GetFloatVal(), 1e-9)
	default:
		t.Fatalf("unexpected value type")
	}
}

func TestRewrite_Range_AND_NoMerge_Int_WithFloatLiteral(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	_, err := parser.ParseExpr(helper, `Int64Field > 10 and Int64Field > 15.0`, nil)
	// keeping this test so that we know the parser will not accept this expression, so we
	// don't need to optimize it.
	require.Error(t, err)
}

func TestRewrite_Range_Tie_Inclusive_Float(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// OR: >=10 or >10 -> >=10 (weaken prefers inclusive)
	expr, err := parser.ParseExpr(helper, `FloatField >= 10 or FloatField > 10`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_GreaterEqual, ure.GetOp())
	// AND: >=10 and >10 -> >10 (tighten prefers strict)
	expr, err = parser.ParseExpr(helper, `FloatField >= 10 and FloatField > 10`, nil)
	require.NoError(t, err)
	ure = expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_GreaterThan, ure.GetOp())
}

// VarChar range optimization tests
func TestRewrite_Range_VarChar_AND_Strengthen(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `VarCharField > "a" and VarCharField > "b"`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_GreaterThan, ure.GetOp())
	require.Equal(t, "b", ure.GetValue().GetStringVal())
}

func TestRewrite_Range_VarChar_OR_Weaken_Upper(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `VarCharField < "m" or VarCharField < "z"`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_LessThan, ure.GetOp())
	require.Equal(t, "z", ure.GetValue().GetStringVal())
}

func buildSchemaHelperWithArraysT(t *testing.T) *typeutil.SchemaHelper {
	fields := []*schemapb.FieldSchema{
		{FieldID: 201, Name: "ArrayInt", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
		{FieldID: 202, Name: "ArrayFloat", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Double},
		{FieldID: 203, Name: "ArrayVarchar", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar},
		{FieldID: 204, Name: "ArrayBool", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Bool},
		{FieldID: 205, Name: "NullableArrayInt", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true},
	}
	schema := &schemapb.CollectionSchema{
		Name:   "rewrite_array_test",
		AutoID: false,
		Fields: fields,
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	return helper
}

func buildSchemaHelperWithStructArrayT(t *testing.T) *typeutil.SchemaHelper {
	structArrayField := &schemapb.StructArrayFieldSchema{
		FieldID: 301,
		Name:    "struct_array",
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:     302,
				Name:        "struct_array[sub_str]",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_VarChar,
			},
			{
				FieldID:     303,
				Name:        "struct_array[sub_int]",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_Int64,
			},
		},
	}
	schema := &schemapb.CollectionSchema{
		Name:              "rewrite_struct_array_test",
		AutoID:            false,
		StructArrayFields: []*schemapb.StructArrayFieldSchema{structArrayField},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	return helper
}

func TestRejectWholeArrayRanges(t *testing.T) {
	helper := buildSchemaHelperWithArraysT(t)
	for _, filter := range []string{`ArrayInt > 10`, `ArrayFloat > 10.5`, `ArrayVarchar > "a"`} {
		_, err := parser.ParseExpr(helper, filter, nil)
		require.Error(t, err, filter)
	}
}

// helper to flatten AND tree into list of exprs
func collectAndExprs(e *planpb.Expr, out *[]*planpb.Expr) {
	if be := e.GetBinaryExpr(); be != nil && be.GetOp() == planpb.BinaryExpr_LogicalAnd {
		collectAndExprs(be.GetLeft(), out)
		collectAndExprs(be.GetRight(), out)
		return
	}
	*out = append(*out, e)
}

func TestRewrite_Range_ArrayIndex_ContradictionsKeepPredicate(t *testing.T) {
	helper := buildSchemaHelperWithArraysT(t)

	for _, exprStr := range []string{
		`ArrayInt[0] > 100 and ArrayInt[0] < 50`,
		`not (ArrayInt[0] > 100 and ArrayInt[0] < 50)`,
	} {
		expr, err := parser.ParseExpr(helper, exprStr, nil)
		require.NoError(t, err, exprStr)
		require.NotNil(t, expr, exprStr)
		require.False(t, isPlanFalse(expr), "indexed array must not fold to valid false when the index can be out of range: %s", exprStr)
		require.False(t, isPlanTrue(expr), "indexed array under NOT must not fold to valid true when the index can be out of range: %s", exprStr)
	}
}

func TestRewrite_Range_StructArrayIndex_ContradictionsKeepPredicate(t *testing.T) {
	helper := buildSchemaHelperWithStructArrayT(t)

	for _, exprStr := range []string{
		`struct_array[0][sub_int] > 100 and struct_array[0][sub_int] < 50`,
		`not (struct_array[0][sub_int] > 100 and struct_array[0][sub_int] < 50)`,
	} {
		expr, err := parser.ParseExpr(helper, exprStr, nil)
		require.NoError(t, err, exprStr)
		require.NotNil(t, expr, exprStr)
		require.False(t, isPlanFalse(expr), "indexed struct array must not fold to valid false when the element can be missing: %s", exprStr)
		require.False(t, isPlanTrue(expr), "indexed struct array under NOT must not fold to valid true when the element can be missing: %s", exprStr)
	}
}

// Test invalid BinaryRangeExpr: lower > upper → false
func TestRewrite_Range_AND_InvalidRange_LowerGreaterThanUpper(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// Int64Field > 100 AND Int64Field < 50 → false (impossible range)
	expr, err := parser.ParseExpr(helper, `Int64Field > 100 and Int64Field < 50`, nil)
	require.NoError(t, err)
	require.True(t, isPlanFalse(expr))
}

// Test invalid BinaryRangeExpr: lower == upper with exclusive bounds → false
func TestRewrite_Range_AND_InvalidRange_EqualBoundsExclusive(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// Int64Field > 50 AND Int64Field < 50 → false (exclusive on equal bounds)
	expr, err := parser.ParseExpr(helper, `Int64Field > 50 and Int64Field < 50`, nil)
	require.NoError(t, err)
	require.True(t, isPlanFalse(expr))
}

// Test invalid BinaryRangeExpr: lower == upper with one exclusive → false
func TestRewrite_Range_AND_InvalidRange_EqualBoundsOneExclusive(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// Int64Field >= 50 AND Int64Field < 50 → false (one exclusive on equal bounds)
	expr, err := parser.ParseExpr(helper, `Int64Field >= 50 and Int64Field < 50`, nil)
	require.NoError(t, err)
	require.True(t, isPlanFalse(expr))
}

// Test valid BinaryRangeExpr: lower == upper with both inclusive → valid
func TestRewrite_Range_AND_ValidRange_EqualBoundsBothInclusive(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// Int64Field >= 50 AND Int64Field <= 50 → x == 50
	expr, err := parser.ParseExpr(helper, `Int64Field >= 50 and Int64Field <= 50`, nil)
	require.NoError(t, err)
	assertUnaryBound(t, expr, &unaryBound{op: planpb.OpType_Equal, kind: boundInt, intV: 50})
}

// Test invalid BinaryRangeExpr with float: lower > upper → false
func TestRewrite_Range_AND_InvalidRange_Float_LowerGreaterThanUpper(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// FloatField > 99.9 AND FloatField < 10.5 → false
	expr, err := parser.ParseExpr(helper, `FloatField > 99.9 and FloatField < 10.5`, nil)
	require.NoError(t, err)
	require.True(t, isPlanFalse(expr))
}

// Test invalid BinaryRangeExpr with string: lower > upper → false
func TestRewrite_Range_AND_InvalidRange_String_LowerGreaterThanUpper(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// VarCharField > "zebra" AND VarCharField < "apple" → false
	expr, err := parser.ParseExpr(helper, `VarCharField > "zebra" and VarCharField < "apple"`, nil)
	require.NoError(t, err)
	require.True(t, isPlanFalse(expr))
}

func TestRewrite_Range_AND_InvalidRange_Nullable_KeepsPredicate(t *testing.T) {
	helper := buildSchemaHelperForRewriteNullableT(t)

	expr, err := parser.ParseExpr(helper, `NullableInt64Field > 100 and NullableInt64Field < 50`, nil)
	require.NoError(t, err)
	require.NotNil(t, expr.GetBinaryExpr())
}

func TestRewrite_Range_AND_InvalidRange_Nullable_UnderNotDoesNotBecomeAlwaysTrue(t *testing.T) {
	helper := buildSchemaHelperForRewriteNullableT(t)

	for _, exprStr := range []string{
		`not (NullableInt64Field > 100 and NullableInt64Field < 50)`,
		`not ((NullableInt64Field > 10 and NullableInt64Field < 20) and (NullableInt64Field > 30 and NullableInt64Field < 40))`,
	} {
		expr, err := parser.ParseExpr(helper, exprStr, nil)
		require.NoError(t, err, exprStr)
		require.NotNil(t, expr.GetUnaryExpr(), "nullable impossible range under NOT should remain negated: %s", exprStr)
	}
}

// Test AlwaysFalse propagation through nested AND expressions
func TestRewrite_AlwaysFalse_Propagation_DeepNesting(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// Deep nesting: (Int64Field > 10) AND ((Int64Field > 20) AND (Int64Field > 100 AND Int64Field < 50))
	// The innermost (Int64Field > 100 AND Int64Field < 50) should become AlwaysFalse
	// This AlwaysFalse should propagate up through all ANDs, making the entire expression AlwaysFalse
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10) and ((Int64Field > 20) and (Int64Field > 100 and Int64Field < 50))`, nil)
	require.NoError(t, err)
	// Should propagate to become AlwaysFalse at top level
	require.True(t, isPlanFalse(expr), "AlwaysFalse should propagate to top level")
}

// Test AlwaysFalse elimination in OR expressions
func TestRewrite_AlwaysFalse_Elimination_InOR(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (Int64Field > 10) OR ((Int64Field > 20) OR (Int64Field > 100 AND Int64Field < 50))
	// The innermost becomes AlwaysFalse, should be eliminated from OR
	// Result should be: Int64Field > 10 OR Int64Field > 20 → Int64Field > 10 (weaker bound)
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10) or ((Int64Field > 20) or (Int64Field > 100 and Int64Field < 50))`, nil)
	require.NoError(t, err)
	// Should simplify to single range condition: Int64Field > 10
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure, "AlwaysFalse should be eliminated, leaving simplified range")
	require.Equal(t, planpb.OpType_GreaterEqual, ure.GetOp())
	require.Equal(t, int64(11), ure.GetValue().GetInt64Val())
}

// Test complex double negation: NOT NOT AlwaysTrue → AlwaysTrue
func TestRewrite_DoubleNegation_ToAlwaysTrue(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `not (Int64Field > 100 and Int64Field < 50)`, nil)
	require.NoError(t, err)
	require.True(t, isPlanTrue(expr))
}

// Test complex nested double negation with multiple layers
func TestRewrite_ComplexDoubleNegation_MultiLayer(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `not ((Int64Field > 100 and Int64Field < 50) or (FloatField > 99.9 and FloatField < 10.5))`, nil)
	require.NoError(t, err)
	require.True(t, isPlanTrue(expr))
}

// Test AlwaysTrue in AND with normal conditions gets eliminated
func TestRewrite_AlwaysTrue_Elimination_InAND(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (Int64Field > 10) AND NOT(Int64Field > 100 AND Int64Field < 50)
	// The second part becomes AlwaysTrue, should be eliminated from AND
	// Result should be just: Int64Field > 10
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10) and not (Int64Field > 100 and Int64Field < 50)`, nil)
	require.NoError(t, err)
	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure)
	require.Equal(t, planpb.OpType_GreaterThan, ure.GetOp())
	require.Equal(t, int64(10), ure.GetValue().GetInt64Val())
}

func TestRewriteFoldedBooleanConstants(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	truth, err := parser.ParseExpr(helper, "1 == 1", nil)
	require.NoError(t, err)
	require.True(t, isPlanTrue(truth))

	falsity, err := parser.ParseExpr(helper, "1 == 2", nil)
	require.NoError(t, err)
	require.True(t, isPlanFalse(falsity))
}

func TestRewriteIndexedArrayRanges(t *testing.T) {
	helper := buildSchemaHelperWithArraysT(t)
	for _, tc := range []struct{ name, query, expected string }{
		{"integer stronger bound", `ArrayInt[0] > 10 and ArrayInt[0] > 20`, `ArrayInt[0] > 20`},
		{"float weaker bound", `ArrayFloat[0] > 10 or ArrayFloat[0] > 20.5`, `ArrayFloat[0] > 10`},
		{"varchar interval", `ArrayVarchar[0] > "a" and ArrayVarchar[0] < "m"`, `ArrayVarchar[0] > "a" and ArrayVarchar[0] < "m"`},
		{"different indexes", `ArrayInt[0] > 10 and ArrayInt[1] > 20 and ArrayInt[0] < 20`, `ArrayInt[0] > 10 and (ArrayInt[1] > 20 and ArrayInt[0] < 20)`},
		{"membership", `ArrayInt[0] == 1 or ArrayInt[0] == 3`, `ArrayInt[0] in [1, 3]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configure := pt.Switches(t)
			configure(false, false)
			expected, err := parser.ParseExpr(helper, tc.expected, nil)
			require.NoError(t, err)
			configure(false, true)
			got, err := parser.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			var expectedParts, actualParts []*planpb.Expr
			collectAndExprs(expected, &expectedParts)
			collectAndExprs(got, &actualParts)
			require.Len(t, actualParts, len(expectedParts))
			for i := range expectedParts {
				require.True(t, proto.Equal(expectedParts[i], actualParts[i]), "expected %v, got %v", expected, got)
			}
		})
	}
}
