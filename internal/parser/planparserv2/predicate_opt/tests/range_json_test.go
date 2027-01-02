package tests

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	pt "github.com/milvus-io/milvus/internal/parser/planparserv2/internal/predicatetest"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func buildSchemaHelperWithJSON(t *testing.T) *typeutil.SchemaHelper {
	fields := []*schemapb.FieldSchema{
		{FieldID: 101, Name: "Int64Field", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "JSONField", DataType: schemapb.DataType_JSON},
		{FieldID: 103, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
		{FieldID: 104, Name: "NullableJSONField", DataType: schemapb.DataType_JSON, Nullable: true},
	}
	schema := &schemapb.CollectionSchema{
		Name:               "rewrite_json_test",
		AutoID:             false,
		Fields:             fields,
		EnableDynamicField: true,
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	return helper
}

func TestRewrite_JSON_NestedPath_NullableColumnInfo(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)

	expr, err := parser.ParseExpr(helper, `NullableJSONField["age"] in [1, 2]`, nil)
	require.NoError(t, err)
	term := expr.GetTermExpr()
	require.NotNil(t, term)
	require.True(t, term.GetColumnInfo().GetNullable())
	require.Equal(t, []string{"age"}, term.GetColumnInfo().GetNestedPath())
}

func TestRewrite_JSON_NestedPath_Nullable_TautologyKeepsPredicate(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)

	expr, err := parser.ParseExpr(helper, `NullableJSONField["age"] in [1, 2] or NullableJSONField["age"] != 1`, nil)
	require.NoError(t, err)
	require.NotNil(t, expr.GetBinaryExpr())
}

func TestRewrite_JSON_NestedPath_Nullable_ContradictionsKeepPredicate(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)

	for _, exprStr := range []string{
		`NullableJSONField["age"] in [1] and NullableJSONField["age"] == 2`,
		`NullableJSONField["age"] > 100 and NullableJSONField["age"] < 50`,
		`not (NullableJSONField["age"] in [1] and NullableJSONField["age"] == 2)`,
		`not (NullableJSONField["age"] > 100 and NullableJSONField["age"] < 50)`,
	} {
		expr, err := parser.ParseExpr(helper, exprStr, nil)
		require.NoError(t, err, exprStr)
		require.NotNil(t, expr, exprStr)
		require.False(t, isPlanFalse(expr), "nullable JSON path must not fold to valid false: %s", exprStr)
		require.False(t, isPlanTrue(expr), "nullable JSON path under NOT must not fold to valid true: %s", exprStr)
	}
}

func TestRewrite_JSON_NestedPath_NonNullable_ContradictionsKeepPredicate(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)

	for _, exprStr := range []string{
		`JSONField["age"] in [1] and JSONField["age"] == 2`,
		`JSONField["age"] > 100 and JSONField["age"] < 50`,
		`not (JSONField["age"] in [1] and JSONField["age"] == 2)`,
		`not (JSONField["age"] > 100 and JSONField["age"] < 50)`,
	} {
		expr, err := parser.ParseExpr(helper, exprStr, nil)
		require.NoError(t, err, exprStr)
		require.NotNil(t, expr, exprStr)
		require.False(t, isPlanFalse(expr), "JSON path must not fold to valid false when the path can be missing: %s", exprStr)
		require.False(t, isPlanTrue(expr), "JSON path under NOT must not fold to valid true when the path can be missing: %s", exprStr)
	}
}

func TestRewrite_JSON_RootValue_DynamicTypeKeepsThreeValuedPredicates(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)

	for _, exprStr := range []string{
		`JSONField in [1, 2] or JSONField != 1`,
		`JSONField in [1, 2] and JSONField == 3`,
		`JSONField > 100 and JSONField < 50`,
		`not (JSONField > 100 and JSONField < 50)`,
	} {
		expr, err := parser.ParseExpr(helper, exprStr, nil)
		require.NoError(t, err, exprStr)
		require.NotNil(t, expr, exprStr)
		require.False(t, isPlanFalse(expr),
			"JSON type mismatch can be UNKNOWN, so the predicate must not fold to false: %s", exprStr)
		require.False(t, isPlanTrue(expr),
			"JSON type mismatch can be UNKNOWN, so the predicate must not fold to true: %s", exprStr)
	}
}

func TestRewrite_JSON_InWithRangeTypeMismatchSkipsOptimization(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)

	expr, err := parser.ParseExpr(helper,
		`JSONField["v"] in [1, 2] and JSONField["v"] >= "2"`, nil)
	require.NoError(t, err)
	require.NotNil(t, expr.GetBinaryExpr())
	require.NotNil(t, findTermExpr(expr))
	require.NotNil(t, findUnaryRangeExpr(expr, planpb.OpType_GreaterEqual))
}

func TestRewrite_JSON_NestedPath_ScalarNotEqualRewriteAllowed(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)

	for _, exprStr := range []string{
		`not (JSONField["age"] == 1)`,
		`JSONField["age"] not in [1]`,
	} {
		expr, err := parser.ParseExpr(helper, exprStr, nil)
		require.NoError(t, err, exprStr)
		require.NotNil(t, expr, exprStr)
		unaryRange := expr.GetUnaryRangeExpr()
		require.NotNil(t, unaryRange, "scalar JSON NOT equality should become !=: %s", exprStr)
		require.Equal(t, planpb.OpType_NotEqual, unaryRange.GetOp(), exprStr)
	}
}

func TestRewrite_JSON_NestedPath_ArrayKeepsNegatedEquality(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)

	for _, exprStr := range []string{
		`not (JSONField["arr"] == [1, 2])`,
		`JSONField["arr"] not in [[1, 2]]`,
	} {
		expr, err := parser.ParseExpr(helper, exprStr, nil)
		require.NoError(t, err, exprStr)
		require.NotNil(t, expr, exprStr)
		require.NotNil(t, expr.GetUnaryExpr(), exprStr)
		require.Equal(t, planpb.UnaryExpr_Not, expr.GetUnaryExpr().GetOp())
		eq := expr.GetUnaryExpr().GetChild().GetUnaryRangeExpr()
		require.Equal(t, planpb.OpType_Equal, eq.GetOp(), exprStr)
		require.Len(t, eq.GetValue().GetArrayVal().GetArray(), 2)
	}
}

func TestRewrite_JSON_NestedPath_ArrayNotEqualsKeepPredicates(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)

	expr, err := parser.ParseExpr(helper, `JSONField["arr"] != [1, 2] and JSONField["arr"] != [3, 4]`, nil)
	require.NoError(t, err)
	require.NotNil(t, expr.GetBinaryExpr(), "array-valued JSON != chain must not become NOT(IN)")
}

// Test JSON field with mixed type categories - should NOT merge
// Note: Numeric types (int and float) ARE compatible, but numeric and string are not
func TestRewrite_JSON_MixedTypes_NoMerge(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)
	// JSONField["value"] > 10 (numeric) and JSONField["value"] > "hello" (string)
	// These should remain separate as they have different type categories
	expr, err := parser.ParseExpr(helper, `JSONField["value"] > 10 and JSONField["value"] > "hello"`, nil)
	require.NoError(t, err)
	be := expr.GetBinaryExpr()
	require.NotNil(t, be, "should remain as binary expr (AND)")
	require.Equal(t, planpb.BinaryExpr_LogicalAnd, be.GetOp())
	// Both sides should be UnaryRangeExpr
	require.NotNil(t, be.GetLeft().GetUnaryRangeExpr())
	require.NotNil(t, be.GetRight().GetUnaryRangeExpr())
}

// Test JSON field with mixed type categories in OR - should NOT merge
func TestRewrite_JSON_MixedTypes_OR_NoMerge(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)
	expr, err := parser.ParseExpr(helper, `JSONField["data"] > 100 or JSONField["data"] > "text"`, nil)
	require.NoError(t, err)
	be := expr.GetBinaryExpr()
	require.NotNil(t, be, "should remain as binary expr (OR)")
	require.Equal(t, planpb.BinaryExpr_LogicalOr, be.GetOp())
}

// Test different nested paths - should NOT merge
func TestRewrite_JSON_DifferentPaths_NoMerge(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)
	expr, err := parser.ParseExpr(helper, `JSONField["a"] > 10 and JSONField["b"] > 20`, nil)
	require.NoError(t, err)
	be := expr.GetBinaryExpr()
	require.NotNil(t, be, "different paths should not merge")
	require.Equal(t, planpb.BinaryExpr_LogicalAnd, be.GetOp())
}

// Assert the reduced bounds and literal payloads at the parser boundary.
func TestRewriteJSONRanges(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)
	for _, tc := range []struct{ name, query, want string }{
		{"BinaryRange_AND_JSON", `(JSONField["price"] > 10 and JSONField["price"] < 100) and (JSONField["price"] > 20 and JSONField["price"] < 80)`, `JSONField["price"] > 20 and JSONField["price"] < 80`},
		{"BinaryRange_OR_JSON_Overlapping", `(JSONField["score"] > 1.0 and JSONField["score"] < 3.0) or (JSONField["score"] > 2.5 and JSONField["score"] < 5.0)`, `JSONField["score"] > 1.0 and JSONField["score"] < 5.0`},
		{"JSON_InWithRangeUsesLiteralType", `JSONField["v"] in [1, 2, 3] and JSONField["v"] >= 2`, `JSONField["v"] in [2,3]`},
		{"JSON_InWithRangePreservesLargeInt64Precision", `JSONField["v"] in [9007199254740992, 9007199254740993] and JSONField["v"] >= 9007199254740993`, `JSONField["v"] == 9007199254740993`},
		{"JSON_Int_AND_Strengthen", `JSONField["price"] > 10 and JSONField["price"] > 20`, `JSONField["price"] > 20`},
		{"JSON_IntRangePreservesLargeInt64Precision0", `JSONField["v"] >= 9007199254740992 and JSONField["v"] >= 9007199254740993`, `JSONField["v"] >= 9007199254740993`},
		{"JSON_IntRangePreservesLargeInt64Precision1", `JSONField["v"] >= 9007199254740993 and JSONField["v"] >= 9007199254740992`, `JSONField["v"] >= 9007199254740993`},
		{"JSON_IntRangePreservesLargeInt64Precision2", `JSONField["v"] >= 9007199254740992.0 and JSONField["v"] >= 9007199254740993`, `JSONField["v"] >= 9007199254740993`},
		{"JSON_IntOrRangePreservesLargeInt64Precision0", `JSONField["v"] >= 9007199254740993 or JSONField["v"] >= 9007199254740992`, `JSONField["v"] >= 9007199254740992`},
		{"JSON_IntOrRangePreservesLargeInt64Precision1", `JSONField["v"] >= 9007199254740992 or JSONField["v"] >= 9007199254740993`, `JSONField["v"] >= 9007199254740992`},
		{"JSON_AndBinaryRangesPreservesLargeInt64Precision", `(JSONField["v"] >= 9007199254740992 and JSONField["v"] <= 9007199254740996) and ` +
			`(JSONField["v"] >= 9007199254740993 and JSONField["v"] <= 9007199254740995)`, `JSONField["v"] >= 9007199254740993 and JSONField["v"] <= 9007199254740995`},
		{"JSON_OrBinaryRangesPreservesLargeInt64Precision", `(JSONField["v"] >= 9007199254740993 and JSONField["v"] <= 9007199254740995) or ` +
			`(JSONField["v"] >= 9007199254740992 and JSONField["v"] <= 9007199254740996)`, `JSONField["v"] >= 9007199254740992 and JSONField["v"] <= 9007199254740996`},
		{"JSON_Int_AND_ToBinaryRange", `JSONField["price"] > 10 and JSONField["price"] < 50`, `JSONField["price"] > 10 and JSONField["price"] < 50`},
		{"JSON_Float_AND_Strengthen_Mixed", `JSONField["score"] > 10 and JSONField["score"] > 15.5`, `JSONField["score"] > 15.5`},
		{"JSON_String_AND_Strengthen", `JSONField["name"] > "alice" and JSONField["name"] > "bob"`, `JSONField["name"] > "bob"`},
		{"JSON_String_AND_ToBinaryRange", `JSONField["name"] >= "alice" and JSONField["name"] <= "zebra"`, `JSONField["name"] >= "alice" and JSONField["name"] <= "zebra"`},
		{"JSON_Int_OR_Weaken", `JSONField["age"] > 10 or JSONField["age"] > 20`, `JSONField["age"] > 10`},
		{"JSON_String_OR_Weaken_Upper", `JSONField["category"] < "electronics" or JSONField["category"] < "sports"`, `JSONField["category"] < "sports"`},
		{"JSON_NumericTypes_Merge", `JSONField["value"] > 10.5 and JSONField["value"] > 20`, `JSONField["value"] > 20`},
		{"DynamicField_Int_AND_Strengthen", `$meta["count"] > 5 and $meta["count"] > 15`, `$meta["count"] > 15`},
		{"DynamicField_Float_AND_ToBinaryRange", `$meta["rating"] >= 1.0 and $meta["rating"] <= 5.0`, `$meta["rating"] >= 1.0 and $meta["rating"] <= 5.0`},
		{"JSON_NestedPath_AND_Strengthen", `JSONField["user"]["age"] > 18 and JSONField["user"]["age"] > 21`, `JSONField["user"]["age"] > 21`},
		{"JSON_AND_EquivalentBounds", `JSONField["x"] >= 10 and JSONField["x"] > 10`, `JSONField["x"] > 10`},
		{"JSON_OR_EquivalentBounds", `JSONField["x"] >= 10 or JSONField["x"] > 10`, `JSONField["x"] >= 10`},
		{"JSON_And_Scalar_Independent", `Int64Field > 10 and Int64Field > 20 and JSONField["price"] > 5 and JSONField["price"] > 15`, `Int64Field > 20 and JSONField["price"] > 15`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configure := pt.Switches(t)
			configure(false, false)
			source := parseRaw(t, helper, tc.query)
			want := parseRaw(t, helper, tc.want)
			configure(true, true)
			got, err := parser.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			require.True(t, proto.Equal(want, got), "want %s, got %s", want, got)
			pt.RequireSameThreeValued(t, source, got, jsonRangeRows(), tc.query)
			pt.RequireSameThreeValued(t, pt.Negate(source), pt.Negate(got), jsonRangeRows(), "NOT "+tc.query)
		})
	}
}

// Include fractional values, precision boundaries and non-scalar JSON kinds.
func jsonRangeRows() []pt.Row {
	values := []any{
		nil, true, false, "", "alice", "bob", "electronics", "sports", "zebra",
		[]any{},
		map[string]any{},
		int64(math.MinInt64), int64(math.MaxInt64), int64(9007199254740992), int64(9007199254740993), int64(9007199254740994), int64(9007199254740995), int64(9007199254740996),
		math.Inf(-1), math.Inf(1), math.NaN(), math.Copysign(0, -1),
	}
	for i := int64(-1); i <= 101; i++ {
		values = append(values, i, float64(i)+0.5)
	}
	rows := []pt.Row{{}, {102: map[string]any{}, 103: map[string]any{}}}
	for _, value := range values {
		object := map[string]any{"v": value, "price": value, "score": value, "name": value, "age": value, "category": value, "value": value, "count": value, "rating": value, "x": value, "user": map[string]any{"age": value}}
		for _, scalar := range []any{nil, int64(10), int64(20), int64(21), int64(30)} {
			rows = append(rows, pt.Row{101: scalar, 102: object, 103: object})
		}
	}
	return rows
}
