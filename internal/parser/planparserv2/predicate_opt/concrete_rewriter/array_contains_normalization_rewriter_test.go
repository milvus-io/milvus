package concrete_rewriter

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Creates independent catalogs with optional missing or ambiguous targets.
func normalizationContext(element *semantics.Type, targets int, evaluations *int) *fc.FunctionContext {
	array := semantics.NewArrayType(element, false)
	var entries []declarations.FunctionDeclaration
	var implementations []fc.ImplementationRegistration
	for i := 0; i <= targets; i++ {
		builtin, second := fu.BuiltInArrayContainsAny, array
		name := "any"
		if i > 0 {
			builtin, second, name = fu.BuiltInArrayContains, element, "contains"
			if i == 2 {
				name = "another_contains"
			}
		}
		policies := []fu.NullPolicy{fu.PropagateNull, fu.NullPolicyUnspecified}
		metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{array, second}, semantics.BoolType), name, utils.Some(builtin), utils.Optional[fu.OperatorType]{}, policies)
		declaration := functions.DeclarationFromMetadata(fu.NewFunctionName("normalization", name), metadata)
		entries = append(entries, declaration)
		implementations = append(implementations, fc.ImplementationRegistration{Name: declaration.Name, Signature: declaration.Signature, Implementation: func([]*semantics.Value) (*semantics.Value, error) {
			*evaluations++
			return semantics.NewBool(semantics.BoolType, true), nil
		}})
	}
	return fc.NewFunctionContext(fc.NewFunctionCatalog(entries), implementations)
}

func normalizationCall(t *testing.T, ctx *fc.FunctionContext, input, candidates expressions.Expression) *expressions.CallExpression {
	t.Helper()
	handle, err := ctx.LookupBuiltInFunction(fu.BuiltInArrayContainsAny, []*semantics.Type{input.Type(), candidates.Type()})
	require.NoError(t, err)
	call, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{input, candidates})
	require.NoError(t, err)
	return call
}

// Preserve generic element Values, nullable result Types and context ownership without executing either function.
func TestArrayContainsNormalization(t *testing.T) {
	integer := semantics.NewInteger(semantics.Int64Type, 7)
	bound := uint64(8)
	text := semantics.NewVarChar(semantics.NewVarCharType(&bound, false), "seven")
	nested := semantics.NewArray(semantics.NewArrayType(integer.Type(), false), []*semantics.Value{integer})
	for _, value := range []*semantics.Value{integer, text, nested} {
		for _, nullable := range []bool{false, true} {
			array := semantics.NewArrayType(value.Type(), false)
			input := cleanupLiteral(t, semantics.NewArray(array.WithNullability(nullable), []*semantics.Value{value}))
			candidates := cleanupLiteral(t, semantics.NewArray(array, []*semantics.Value{value}))
			evaluations := 0
			ctx := normalizationContext(value.Type(), 1, &evaluations)
			call := normalizationCall(t, ctx, input, candidates)
			tree := rewriter.NewExpressionTreeRewriter[struct{}](NewArrayContainsNormalizationRewriter())
			result, err := tree.Rewrite(call, struct{}{})
			require.NoError(t, err)
			replacement := result.(*expressions.CallExpression)
			metadata, err := ctx.Metadata(replacement.Handle())
			require.NoError(t, err)
			name, _ := metadata.BuiltInName().Get()
			require.Equal(t, fu.BuiltInArrayContains, name)
			require.Same(t, ctx, replacement.Context())
			require.True(t, result.Type().Equal(call.Type()))
			require.Same(t, input, result.ChildAt(0))
			require.True(t, value.Equal(result.ChildAt(1).(*expressions.LiteralExpression).Value()))
			require.Same(t, candidates, call.ChildAt(1))
			again, err := tree.Rewrite(result, struct{}{})
			require.NoError(t, err)
			require.Same(t, result, again)
			require.Zero(t, evaluations)
		}
	}
}

// Distinguish shape misses and a missing overload from an ambiguous target or stale source handle.
func TestArrayContainsNormalizationBoundaries(t *testing.T) {
	value := semantics.NewInteger(semantics.Int64Type, 7)
	array := semantics.NewArrayType(value.Type(), false)
	input := cleanupLiteral(t, semantics.NewArray(array, []*semantics.Value{value}))
	for _, tc := range []struct {
		name           string
		count, targets int
		failure        fc.CatalogErrorCategory
	}{
		{"empty", 0, 1, 0},
		{"multiple", 2, 1, 0},
		{"missing target", 1, 0, 0},
		{"ambiguous target", 1, 2, fc.AmbiguousLookup},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evaluations := 0
			ctx := normalizationContext(value.Type(), tc.targets, &evaluations)
			values := make([]*semantics.Value, tc.count)
			for i := range values {
				values[i] = value
			}
			candidates := cleanupLiteral(t, semantics.NewArray(array, values))
			call := normalizationCall(t, ctx, input, candidates)
			result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewArrayContainsNormalizationRewriter()).Rewrite(call, struct{}{})
			if tc.failure != 0 {
				require.Nil(t, result)
				var failure *fc.CatalogError
				require.ErrorAs(t, err, &failure)
				require.Equal(t, tc.failure, failure.Category())
			} else {
				require.NoError(t, err)
				require.Same(t, call, result)
			}
			require.Zero(t, evaluations)
		})
	}
	evaluations := 0
	ctx := normalizationContext(value.Type(), 1, &evaluations)
	call := normalizationCall(t, ctx, input, input)
	// A stale source context must fail metadata inspection, never become a benign lookup miss.
	saved := *ctx
	defer func() { *ctx = saved }()
	*ctx = *fc.NewFunctionContext(fc.NewFunctionCatalog(nil), nil)
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewArrayContainsNormalizationRewriter()).Rewrite(call, struct{}{})
	require.Nil(t, result)
	var failure *fc.CatalogError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fc.IncompatibleHandle, failure.Category())
}

type normalizationObserver struct {
	*ArrayContainsNormalizationRewriter
	input, replacement expressions.Expression
	visits             int
}

func (r *normalizationObserver) RewriteLiteral(node *expressions.LiteralExpression, _ struct{}, _ *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	r.visits++
	if node == r.input {
		return utils.Some(r.replacement), nil
	}
	return utils.Optional[expressions.Expression]{}, nil
}

// A missing target retains accepted child changes without repeating traversal or changing the source.
func TestNormalizationRetainsRebuiltCall(t *testing.T) {
	value := semantics.NewInteger(semantics.Int64Type, 7)
	array := semantics.NewArrayType(value.Type(), false)
	input := cleanupLiteral(t, semantics.NewArray(array, []*semantics.Value{value}))
	candidates := cleanupLiteral(t, input.Value())
	replacement := cleanupLiteral(t, input.Value())
	evaluations := 0
	ctx := normalizationContext(value.Type(), 0, &evaluations)
	call := normalizationCall(t, ctx, input, candidates)
	rule := &normalizationObserver{ArrayContainsNormalizationRewriter: NewArrayContainsNormalizationRewriter(), input: input, replacement: replacement}
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(call, struct{}{})
	require.NoError(t, err)
	require.NotSame(t, call, result)
	require.Same(t, replacement, result.ChildAt(0))
	require.Same(t, input, call.ChildAt(0))
	require.Equal(t, 2, rule.visits)
	require.Zero(t, evaluations)
}

// Exercise normalization through export, with both ordinary and template literals.
func TestArrayContainsNormalizationProvenance(t *testing.T) {
	for _, name := range []string{"", "ids"} {
		t.Run("template="+name, func(t *testing.T) {
			value := semantics.NewInteger(semantics.Int64Type, 424242)
			array := semantics.NewArrayType(value.Type(), false)
			input := expressions.NewReferenceExpression(&planpb.ColumnInfo{
				FieldId: 100, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
			}, array, "items")
			values := semantics.NewArray(array, []*semantics.Value{value})
			candidates := expressions.NewLiteralExpression(values)
			if name != "" {
				candidates = expressions.NewTemplateLiteralExpression(values, name)
			}
			evaluations := 0
			ctx := normalizationContext(value.Type(), 1, &evaluations)
			source := normalizationCall(t, ctx, input, candidates)
			tree := rewriter.NewExpressionTreeRewriter[struct{}](NewArrayContainsNormalizationRewriter())
			result, err := tree.Rewrite(source, struct{}{})
			require.NoError(t, err)
			literal := result.ChildAt(1).(*expressions.LiteralExpression)
			require.Equal(t, name, literal.TemplateVariableName())
			require.True(t, value.Equal(literal.Value()))
			require.True(t, source.Type().Equal(result.Type()))
			require.Same(t, input, result.ChildAt(0))
			before, err := source.ToExpr()
			require.NoError(t, err)
			after, err := result.ToExpr()
			require.NoError(t, err)
			require.Equal(t, planpb.JSONContainsExpr_ContainsAny, before.GetJsonContainsExpr().Op)
			require.Equal(t, planpb.JSONContainsExpr_Contains, after.GetJsonContainsExpr().Op)
			require.Equal(t, name, before.GetJsonContainsExpr().TemplateVariableName)
			require.Equal(t, name, after.GetJsonContainsExpr().TemplateVariableName)
			require.Len(t, after.GetJsonContainsExpr().Elements, 1)
			require.Equal(t, int64(424242), after.GetJsonContainsExpr().Elements[0].GetInt64Val())
			require.Same(t, candidates, source.ChildAt(1))
			again, err := tree.Rewrite(result, struct{}{})
			require.NoError(t, err)
			require.Same(t, result, again)
			require.Zero(t, evaluations)
		})
	}
}
