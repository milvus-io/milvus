package tests

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	pt "github.com/milvus-io/milvus/internal/parser/planparserv2/internal/predicatetest"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func TestJSONSingletonBucketServing(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)
	configure := pt.Switches(t)
	for _, enabled := range []bool{false, true} {
		configure(false, enabled)
		single, err := parser.ParseExpr(helper, `JSONField["v"] in [1]`, nil)
		require.NoError(t, err)
		want := `JSONField["v"] in [1]`
		if enabled {
			want = `JSONField["v"] == 1`
		}
		require.True(t, proto.Equal(pt.ParseRaw(t, helper, want), single), "got %v", single)

		// Array equality refuses typed import, so neither scalar branch
		// should be simplified, even when optimization is enabled.
		values := map[string]*schemapb.TemplateValue{
			"items": {Val: &schemapb.TemplateValue_ArrayVal{ArrayVal: &schemapb.TemplateArrayValue{
				Data: &schemapb.TemplateArrayValue_JsonData{JsonData: &schemapb.JSONArray{Data: [][]byte{[]byte(`"v"`), []byte("1"), []byte("[2]")}}},
			}}},
		}
		for _, list := range []string{`[1, "v", [2]]`, `[[2], "v", 1]`, "{items}"} {
			got, err := parser.ParseExpr(helper, `JSONField["v"] not in `+list, values)
			require.NoError(t, err)
			stripped := proto.Clone(got).(*planpb.Expr)
			clearTemplateMetadata(stripped.ProtoReflect())
			require.Equal(t, planpb.UnaryExpr_Not, stripped.GetUnaryExpr().GetOp())
			body := stripped.GetUnaryExpr().GetChild()
			require.Equal(t, planpb.BinaryExpr_LogicalOr, body.GetBinaryExpr().GetOp())
			require.Equal(t, planpb.BinaryExpr_LogicalOr, body.GetBinaryExpr().GetLeft().GetBinaryExpr().GetOp())
			for _, branch := range []string{`JSONField["v"] in [1]`, `JSONField["v"] in ["v"]`} {
				require.Equal(t, 1, pt.CountEqual(body, pt.ParseRaw(t, helper, branch)), "%v", got)
			}
			array := body.GetBinaryExpr().GetRight().GetUnaryRangeExpr()
			require.Equal(t, planpb.OpType_Equal, array.GetOp())
			require.Equal(t, []string{"v"}, array.GetColumnInfo().GetNestedPath())
			items := array.GetValue().GetArrayVal().GetArray()
			require.Len(t, items, 1)
			require.Equal(t, int64(2), items[0].GetInt64Val())
		}
	}
}

func TestJSONScalarBucketTruth(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)
	configure := pt.Switches(t)
	for _, query := range []string{
		`JSONField["v"] in [9007199254740993, 1.5]`,
		`JSONField["v"] in [true, 1, "alice"]`,
	} {
		raw := pt.ParseRaw(t, helper, query)
		for _, enabled := range []bool{false, true} {
			configure(false, enabled)
			got, err := parser.ParseExpr(helper, query, nil)
			require.NoError(t, err)
			pt.RequireSameThreeValued(t, raw, got, jsonRangeRows(), query)
			negated, err := parser.ParseExpr(helper, "not ("+query+")", nil)
			require.NoError(t, err)
			pt.RequireSameThreeValued(t, pt.Negate(raw), negated, jsonRangeRows(), query)
		}
	}
}

func TestRewriteJSONMixedInSplitsHomogeneousTerms(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)
	for _, exprStr := range []string{
		`JSONField["v"] in [1, 2, "3", "4", true, 2.5]`,
		`JSONField["v"] in ["4", 2.5, true, "3", 2, 1]`,
	} {
		expr, err := parser.ParseExpr(helper, exprStr, nil)
		require.NoError(t, err, exprStr)

		assertHomogeneousTerms(t, expr)
		require.Equal(t, map[string]int{
			"bool": 1, "int64": 2, "float": 1, "string": 2,
		}, collectMembershipKinds(expr), exprStr)
	}
}

func TestRewriteJSONMixedNotInNegatesSplitMembership(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)
	expr, err := parser.ParseExpr(helper,
		`JSONField["v"] not in [1, 2, "3"]`, nil)
	require.NoError(t, err)

	unary := expr.GetUnaryExpr()
	require.NotNil(t, unary)
	require.Equal(t, planpb.UnaryExpr_Not, unary.GetOp())
	require.NotNil(t, unary.GetChild().GetBinaryExpr())
	assertHomogeneousTerms(t, unary.GetChild())
	require.Equal(t, map[string]int{"int64": 2, "string": 1},
		collectMembershipKinds(unary.GetChild()))
}

func TestRewriteJSONMixedOrEqualsDoesNotRecombineTypes(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)
	expr, err := parser.ParseExpr(helper,
		`JSONField["v"] == 1 or JSONField["v"] == "1" or JSONField["v"] == 2 or JSONField["v"] == "2"`, nil)
	require.NoError(t, err)

	assertHomogeneousTerms(t, expr)
	require.Equal(t, map[string]int{"int64": 2, "string": 2}, collectMembershipKinds(expr))
}

func TestRewriteJSONCrossTypeInWithNotEqualKeepsBothPredicates(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)
	for _, exprStr := range []string{
		`JSONField["v"] in [1, 2] and JSONField["v"] != "3"`,
		`JSONField["v"] in [1, 2] or JSONField["v"] != "3"`,
	} {
		expr, err := parser.ParseExpr(helper, exprStr, nil)
		require.NoError(t, err, exprStr)
		require.NotNil(t, expr.GetBinaryExpr(), exprStr)
		require.NotNil(t, findTermExpr(expr), exprStr)
		require.NotNil(t, findUnaryRangeExpr(expr, planpb.OpType_NotEqual), exprStr)
		assertHomogeneousTerms(t, expr)
	}
}

func TestRewriteJSONMixedNotEqualsKeepComparisons(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)
	expr, err := parser.ParseExpr(helper,
		`JSONField["v"] != 1 and JSONField["v"] != 2 and JSONField["v"] != "3" and JSONField["v"] != "4"`, nil)
	require.NoError(t, err)

	kinds := make(map[string]int)
	pt.WalkLogical(expr, func(e *planpb.Expr) {
		require.Nil(t, e.GetTermExpr())
		if comparison := e.GetUnaryRangeExpr(); comparison != nil {
			require.Equal(t, planpb.OpType_NotEqual, comparison.GetOp())
			require.Equal(t, []string{"v"}, comparison.GetColumnInfo().GetNestedPath())
			kinds[testValueKind(comparison.GetValue())]++
		}
	})
	require.Equal(t, map[string]int{"int64": 2, "string": 2}, kinds)
}

func TestRewriteJSONMixedNumericPreservesLargeInteger(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)
	expr, err := parser.ParseExpr(helper,
		`JSONField["v"] in [9007199254740993, 1.5]`, nil)
	require.NoError(t, err)

	var integerValues []int64
	pt.WalkLogical(expr, func(current *planpb.Expr) {
		if term := current.GetTermExpr(); term != nil {
			for _, value := range term.GetValues() {
				if testValueKind(value) == "int64" {
					integerValues = append(integerValues, value.GetInt64Val())
				}
			}
		}
		if unary := current.GetUnaryRangeExpr(); unary != nil &&
			unary.GetOp() == planpb.OpType_Equal && testValueKind(unary.GetValue()) == "int64" {
			integerValues = append(integerValues, unary.GetValue().GetInt64Val())
		}
	})
	require.Equal(t, []int64{9007199254740993}, integerValues)
}

func TestRewriteJSONArrayInUsesEqualityBranches(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)
	expr, err := parser.ParseExpr(helper,
		`JSONField["v"] in [[1, 2], [3, 4]]`, nil)
	require.NoError(t, err)
	require.Nil(t, findTermExpr(expr))
	require.Equal(t, map[string]int{"array": 2}, collectMembershipKinds(expr))
}

func assertHomogeneousTerms(t *testing.T, expr *planpb.Expr) {
	t.Helper()
	pt.WalkLogical(expr, func(current *planpb.Expr) {
		term := current.GetTermExpr()
		if term == nil || len(term.GetValues()) == 0 {
			return
		}
		kind := testValueKind(term.GetValues()[0])
		for _, value := range term.GetValues()[1:] {
			require.Equal(t, kind, testValueKind(value),
				"TermExpr contains mixed value types")
		}
	})
}

func collectMembershipKinds(expr *planpb.Expr) map[string]int {
	result := make(map[string]int)
	pt.WalkLogical(expr, func(current *planpb.Expr) {
		if term := current.GetTermExpr(); term != nil {
			for _, value := range term.GetValues() {
				result[testValueKind(value)]++
			}
			return
		}
		if unary := current.GetUnaryRangeExpr(); unary != nil &&
			unary.GetOp() == planpb.OpType_Equal {
			result[testValueKind(unary.GetValue())]++
		}
	})
	return result
}

func testValueKind(value *planpb.GenericValue) string {
	switch value.GetVal().(type) {
	case *planpb.GenericValue_BoolVal:
		return "bool"
	case *planpb.GenericValue_Int64Val:
		return "int64"
	case *planpb.GenericValue_FloatVal:
		return "float"
	case *planpb.GenericValue_StringVal:
		return "string"
	case *planpb.GenericValue_ArrayVal:
		return "array"
	default:
		return "other"
	}
}

// Removes binding annotations so bound and literal inputs can be compared
// structurally.
func clearTemplateMetadata(message protoreflect.Message) {
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		switch field.Name() {
		case "is_template", "template_variable_name":
			message.Clear(field)
		default:
			if field.Kind() == protoreflect.MessageKind {
				if field.IsList() {
					for n := 0; n < value.List().Len(); n++ {
						clearTemplateMetadata(value.List().Get(n).Message())
					}
				} else {
					clearTemplateMetadata(value.Message())
				}
			}
		}
		return true
	})
}
