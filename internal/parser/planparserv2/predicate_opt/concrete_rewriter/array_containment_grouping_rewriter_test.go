package concrete_rewriter

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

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

func groupingContext(element *semantics.Type, targets int, evaluations *int) *fc.FunctionContext {
	array := semantics.NewArrayType(element, false)
	var entries []declarations.FunctionDeclaration
	var registrations []fc.ImplementationRegistration
	for i := 0; i <= targets; i++ {
		name, builtin, second := "contains", fu.BuiltInArrayContains, element
		if i > 0 {
			name, builtin, second = "any", fu.BuiltInArrayContainsAny, array
		}
		if i == 2 {
			name = "another_any"
		}
		metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{array, second}, semantics.BoolType), name, utils.Some(builtin), utils.Optional[fu.OperatorType]{}, []fu.NullPolicy{fu.PropagateNull, fu.NullPolicyUnspecified})
		declaration := functions.DeclarationFromMetadata(fu.NewFunctionName("grouping", name), metadata)
		entries = append(entries, declaration)
		registrations = append(registrations, fc.ImplementationRegistration{Name: declaration.Name, Signature: declaration.Signature, Implementation: func([]*semantics.Value) (*semantics.Value, error) {
			*evaluations++
			return semantics.NewBool(semantics.BoolType, true), nil
		}})
	}
	return fc.NewFunctionContext(fc.NewFunctionCatalog(entries), registrations)
}

func exclusion(t *testing.T, ctx *fc.FunctionContext, input expressions.Expression, candidate *semantics.Value, any bool) *expressions.LogicalExpression {
	t.Helper()
	name := fu.BuiltInArrayContains
	if any {
		name = fu.BuiltInArrayContainsAny
	}
	literal := cleanupLiteral(t, candidate)
	handle, err := ctx.LookupBuiltInFunction(name, []*semantics.Type{input.Type(), literal.Type()})
	require.NoError(t, err)
	call, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{input, literal})
	require.NoError(t, err)
	return flattenLogical(t, expressions.Not, call)
}

// Group flattened conjunctions, preserving interleaved operands, deduplicated candidates and nullable Types.
func TestArrayExclusionGrouping(t *testing.T) {
	for _, nullable := range []bool{false, true} {
		evaluations := 0
		ctx := groupingContext(semantics.Int64Type, 1, &evaluations)
		one, two := semantics.NewInteger(semantics.Int64Type, 1), semantics.NewInteger(semantics.Int64Type, 2)
		array := semantics.NewArrayType(one.Type(), false)
		input := cleanupLiteral(t, semantics.NewArray(array.WithNullability(nullable), []*semantics.Value{one}))
		first := exclusion(t, ctx, input, two, false)
		second := exclusion(t, ctx, input, semantics.NewArray(array, []*semantics.Value{one, two}), true)
		otherInput := cleanupLiteral(t, input.Value())
		otherFirst := exclusion(t, ctx, otherInput, one, false)
		otherSecond := exclusion(t, ctx, otherInput, two, false)
		flag := expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}, semantics.BoolType, "flag")
		root := flattenLogical(t, expressions.And,
			flattenLogical(t, expressions.And, first, otherFirst),
			flattenLogical(t, expressions.And, flag, second, otherSecond))
		before := root.String()
		tree := rewriter.NewExpressionTreeRewriter[struct{}](NewArrayContainmentGroupingRewriter())
		flat, err := rewriter.NewExpressionTreeRewriter[struct{}](NewLogicalFlatteningRewriter()).Rewrite(root, struct{}{})
		require.NoError(t, err)
		result, err := tree.Rewrite(flat, struct{}{})
		require.NoError(t, err)
		wantFirst := exclusion(t, ctx, input, semantics.NewArray(array, []*semantics.Value{two, one}), true)
		wantOther := exclusion(t, ctx, otherInput, semantics.NewArray(array, []*semantics.Value{one, two}), true)
		require.True(t, result.Equal(flattenLogical(t, expressions.And, wantFirst, wantOther, flag)))
		require.True(t, result.Type().Equal(root.Type()))
		require.Equal(t, before, root.String())
		again, err := tree.Rewrite(result, struct{}{})
		require.NoError(t, err)
		require.Same(t, result, again)
		require.Zero(t, evaluations)
	}
}

// Identity and shape boundaries prohibit grouping even when array payloads or catalog meanings look equal.
func TestArrayExclusionGroupingIdentity(t *testing.T) {
	evaluations := 0
	ctx := groupingContext(semantics.Int64Type, 1, &evaluations)
	value := semantics.NewInteger(semantics.Int64Type, 1)
	array := semantics.NewArrayType(value.Type(), false)
	input := cleanupLiteral(t, semantics.NewArray(array, []*semantics.Value{value}))
	other := cleanupLiteral(t, input.Value())
	foreign := groupingContext(value.Type(), 1, &evaluations)
	opaque := expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}, array, "array")
	first := exclusion(t, ctx, input, value, false)
	for _, root := range []*expressions.LogicalExpression{
		flattenLogical(t, expressions.And, first, exclusion(t, ctx, other, value, false)),
		flattenLogical(t, expressions.And, first, exclusion(t, foreign, input, value, false)),
		flattenLogical(t, expressions.And, exclusion(t, ctx, opaque, value, false), exclusion(t, ctx, opaque, value, false)),
		flattenLogical(t, expressions.Or, first, first),
	} {
		result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewArrayContainmentGroupingRewriter()).Rewrite(root, struct{}{})
		require.NoError(t, err)
		require.Same(t, root, result)
	}
	// An empty nested array is one contains candidate, not an empty contains-any list.
	nested := semantics.NewArray(array, nil)
	nestedContext := groupingContext(array, 1, &evaluations)
	nestedInput := cleanupLiteral(t, semantics.NewArray(semantics.NewArrayType(array, false), []*semantics.Value{nested}))
	not := exclusion(t, nestedContext, nestedInput, nested, false)
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewArrayContainmentGroupingRewriter()).Rewrite(flattenLogical(t, expressions.And, not, not), struct{}{})
	require.NoError(t, err)
	payload := result.ChildAt(0).ChildAt(1).(*expressions.LiteralExpression).Value()
	require.Equal(t, 1, payload.ElementCount())
	require.True(t, payload.ElementAt(0).Equal(nested))
	require.Zero(t, evaluations)
}

// A later missing target retains its group, whereas ambiguity aborts all tentative local replacements.
func TestArrayExclusionGroupingPublication(t *testing.T) {
	value := semantics.NewInteger(semantics.Int64Type, 1)
	array := semantics.NewArrayType(value.Type(), false)
	input := cleanupLiteral(t, semantics.NewArray(array, []*semantics.Value{value}))
	for _, targets := range []int{0, 2} {
		evaluations := 0
		good := groupingContext(value.Type(), 1, &evaluations)
		other := groupingContext(value.Type(), targets, &evaluations)
		a, b := exclusion(t, good, input, value, false), exclusion(t, other, input, value, false)
		root := flattenLogical(t, expressions.And, a, b, a, b)
		before := root.String()
		result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewArrayContainmentGroupingRewriter()).Rewrite(root, struct{}{})
		if targets == 2 {
			require.Nil(t, result)
			var failure *fc.CatalogError
			require.ErrorAs(t, err, &failure)
			require.Equal(t, fc.AmbiguousLookup, failure.Category())
		} else {
			require.NoError(t, err)
			require.Same(t, b, result.ChildAt(1))
			require.Same(t, b, result.ChildAt(2))
		}
		require.Equal(t, before, root.String())
		require.Zero(t, evaluations)
	}
}

// Equivalent references group by semantic identity; a different field remains separate.
func TestArrayExclusionReferenceIdentity(t *testing.T) {
	evaluations := 0
	ctx := groupingContext(semantics.Int64Type, 1, &evaluations)
	value := semantics.NewInteger(semantics.Int64Type, 1)
	array := semantics.NewArrayType(value.Type(), false)
	reference := func(id int64) *expressions.ReferenceExpression {
		return expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: id, DataType: array.Kind(), ElementType: value.Type().Kind()}, array, "array")
	}
	first := exclusion(t, ctx, reference(1), value, false)
	for _, id := range []int64{1, 2} {
		root := flattenLogical(t, expressions.And, first, exclusion(t, ctx, reference(id), value, false))
		result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewArrayContainmentGroupingRewriter()).Rewrite(root, struct{}{})
		require.NoError(t, err)
		if id == 1 {
			require.Equal(t, expressions.Not, result.(*expressions.LogicalExpression).Operator())
			require.Same(t, first.ChildAt(0).ChildAt(0), result.ChildAt(0).ChildAt(0))
		} else {
			require.Same(t, root, result)
		}
	}
}

type groupingObserver struct {
	*ArrayContainmentGroupingRewriter
	visits             int
	input, replacement expressions.Expression
}

func (r *groupingObserver) RewriteLiteral(node *expressions.LiteralExpression, _ struct{}, _ *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	r.visits++
	if node == r.input {
		return utils.Some(r.replacement), nil
	}
	return utils.Optional[expressions.Expression]{}, nil
}

// A grouping miss preserves association and accepted boundary rewrites, visiting shared occurrences once.
func TestArrayExclusionGroupingTraversal(t *testing.T) {
	evaluations := 0
	ctx := groupingContext(semantics.Int64Type, 0, &evaluations)
	value := semantics.NewInteger(semantics.Int64Type, 1)
	array := semantics.NewArrayType(value.Type(), false)
	input := cleanupLiteral(t, semantics.NewArray(array, []*semantics.Value{value}))
	replacement := cleanupLiteral(t, input.Value())
	not := exclusion(t, ctx, input, value, false)
	root := flattenLogical(t, expressions.And, flattenLogical(t, expressions.And, not, not), not)
	rule := &groupingObserver{ArrayContainmentGroupingRewriter: NewArrayContainmentGroupingRewriter(), input: input, replacement: replacement}
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(root, struct{}{})
	require.NoError(t, err)
	require.Equal(t, 6, rule.visits)
	require.Equal(t, expressions.And, result.ChildAt(0).(*expressions.LogicalExpression).Operator())
	require.Equal(t, expressions.Not, result.ChildAt(1).(*expressions.LogicalExpression).Operator())
	require.Same(t, replacement, result.ChildAt(1).ChildAt(0).ChildAt(0))
	require.Same(t, input, not.ChildAt(0).ChildAt(0))
	require.Zero(t, evaluations)
}

// Registers scalar Contains and both multi-element containment forms for positive grouping tests.
func containmentContext(element *semantics.Type, evaluations *int) *fc.FunctionContext {
	array := semantics.NewArrayType(element, false)
	specs := []struct {
		name    string
		builtin fu.BuiltInFunctionName
		second  *semantics.Type
	}{
		{"contains", fu.BuiltInArrayContains, element},
		{"any", fu.BuiltInArrayContainsAny, array},
		{"all", fu.BuiltInArrayContainsAll, array},
	}
	var entries []declarations.FunctionDeclaration
	var registrations []fc.ImplementationRegistration
	for _, spec := range specs {
		metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{array, spec.second}, semantics.BoolType), spec.name, utils.Some(spec.builtin), utils.Optional[fu.OperatorType]{}, []fu.NullPolicy{fu.PropagateNull, fu.NullPolicyUnspecified})
		declaration := functions.DeclarationFromMetadata(fu.NewFunctionName("grouping", spec.name), metadata)
		entries = append(entries, declaration)
		registrations = append(registrations, fc.ImplementationRegistration{Name: declaration.Name, Signature: declaration.Signature, Implementation: func([]*semantics.Value) (*semantics.Value, error) {
			*evaluations++
			return semantics.NewBool(semantics.BoolType, true), nil
		}})
	}
	return fc.NewFunctionContext(fc.NewFunctionCatalog(entries), registrations)
}

// Builds a bare containment call over a reference or literal input.
func containmentCall(t *testing.T, ctx *fc.FunctionContext, input expressions.Expression, candidate *semantics.Value, name fu.BuiltInFunctionName) *expressions.CallExpression {
	t.Helper()
	literal := cleanupLiteral(t, candidate)
	handle, err := ctx.LookupBuiltInFunction(name, []*semantics.Type{input.Type(), literal.Type()})
	require.NoError(t, err)
	call, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{input, literal})
	require.NoError(t, err)
	return call
}

// Reports the resolved built-in identity of a call occurrence.
func builtInName(t *testing.T, call *expressions.CallExpression) fu.BuiltInFunctionName {
	t.Helper()
	metadata, err := call.Context().Metadata(call.Handle())
	require.NoError(t, err)
	name, ok := metadata.BuiltInName().Get()
	require.True(t, ok)
	return name
}

// Reports integer candidates of a call's literal operand.
func integerCandidates(t *testing.T, call *expressions.CallExpression) []int64 {
	t.Helper()
	literal := call.ChildAt(1).(*expressions.LiteralExpression)
	values := literal.Value().Elements()
	result := make([]int64, len(values))
	for i, value := range values {
		result[i] = value.Integer()
	}
	return result
}

// Positive OR grouping preserves interleaved operands, column groups, absorption and dedup order.
func TestArrayContainmentPositiveGrouping(t *testing.T) {
	for _, nullable := range []bool{false, true} {
		evaluations := 0
		ctx := containmentContext(semantics.Int64Type, &evaluations)
		array := semantics.NewArrayType(semantics.Int64Type, false)
		reference := func(id int64) *expressions.ReferenceExpression {
			return expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: id, DataType: array.Kind(), ElementType: semantics.Int64Type.Kind(), Nullable: nullable}, array.WithNullability(nullable), "array")
		}
		a, b := reference(201), reference(202)
		integer := func(n int64) *semantics.Value { return semantics.NewInteger(semantics.Int64Type, n) }
		contains := func(input expressions.Expression, n int64) *expressions.CallExpression {
			return containmentCall(t, ctx, input, integer(n), fu.BuiltInArrayContains)
		}
		containsAny := func(input expressions.Expression, ns ...int64) *expressions.CallExpression {
			values := make([]*semantics.Value, len(ns))
			for i, n := range ns {
				values[i] = integer(n)
			}
			return containmentCall(t, ctx, input, semantics.NewArray(semantics.NewArrayType(semantics.Int64Type, false), values), fu.BuiltInArrayContainsAny)
		}
		boolType := semantics.BoolType
		if nullable {
			boolType = semantics.BoolTypeNullable
		}
		marker := func() *expressions.OpaqueExpression {
			return expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}, boolType, "marker")
		}
		before, middle := marker(), marker()
		root := flattenLogical(t, expressions.Or,
			before,
			contains(a, 3),
			middle,
			containsAny(a, 1, 2),
			contains(b, 7),
			contains(a, 4),
			contains(b, 8),
		)
		beforeString := root.String()
		result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewArrayContainmentGroupingRewriter()).Rewrite(root, struct{}{})
		require.NoError(t, err)
		require.Equal(t, 4, result.ChildCount())
		require.Equal(t, expressions.Or, result.(*expressions.LogicalExpression).Operator())
		require.Same(t, before, result.ChildAt(0))
		require.Same(t, middle, result.ChildAt(2))
		mergedA := result.ChildAt(1).(*expressions.CallExpression)
		require.Equal(t, fu.BuiltInArrayContainsAny, builtInName(t, mergedA))
		require.Same(t, a, mergedA.ChildAt(0))
		require.Equal(t, []int64{3, 1, 2, 4}, integerCandidates(t, mergedA))
		mergedB := result.ChildAt(3).(*expressions.CallExpression)
		require.Equal(t, fu.BuiltInArrayContainsAny, builtInName(t, mergedB))
		require.Same(t, b, mergedB.ChildAt(0))
		require.Equal(t, []int64{7, 8}, integerCandidates(t, mergedB))
		require.True(t, result.Type().Equal(root.Type()))
		require.Equal(t, beforeString, root.String())
		require.Zero(t, evaluations)
	}
}

// Each operator absorbs only its compatible multi-element form and leaves the opposite untouched.
func TestArrayContainmentPositiveOperators(t *testing.T) {
	for _, tc := range []struct {
		name     string
		operator expressions.LogicalOperator
		target   fu.BuiltInFunctionName
		opposite fu.BuiltInFunctionName
	}{
		{"or absorbs contains any", expressions.Or, fu.BuiltInArrayContainsAny, fu.BuiltInArrayContainsAll},
		{"and absorbs contains all", expressions.And, fu.BuiltInArrayContainsAll, fu.BuiltInArrayContainsAny},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evaluations := 0
			ctx := containmentContext(semantics.Int64Type, &evaluations)
			array := semantics.NewArrayType(semantics.Int64Type, false)
			reference := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 201, DataType: array.Kind(), ElementType: semantics.Int64Type.Kind()}, array, "array")
			multi := func(values ...int64) *expressions.CallExpression {
				candidates := make([]*semantics.Value, len(values))
				for i, n := range values {
					candidates[i] = semantics.NewInteger(semantics.Int64Type, n)
				}
				return containmentCall(t, ctx, reference, semantics.NewArray(semantics.NewArrayType(semantics.Int64Type, false), candidates), tc.target)
			}
			opposite := containmentCall(t, ctx, reference, semantics.NewArray(semantics.NewArrayType(semantics.Int64Type, false), []*semantics.Value{semantics.NewInteger(semantics.Int64Type, 8), semantics.NewInteger(semantics.Int64Type, 9)}), tc.opposite)
			root := flattenLogical(t, tc.operator,
				containmentCall(t, ctx, reference, semantics.NewInteger(semantics.Int64Type, 1), fu.BuiltInArrayContains),
				opposite,
				multi(2, 3),
			)
			result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewArrayContainmentGroupingRewriter()).Rewrite(root, struct{}{})
			require.NoError(t, err)
			require.Equal(t, 2, result.ChildCount())
			require.Equal(t, tc.operator, result.(*expressions.LogicalExpression).Operator())
			merged := result.ChildAt(0).(*expressions.CallExpression)
			require.Equal(t, tc.target, builtInName(t, merged))
			require.Equal(t, []int64{1, 2, 3}, integerCandidates(t, merged))
			require.Same(t, opposite, result.ChildAt(1))
			require.Zero(t, evaluations)
		})
	}
}

// Both multi-element forms deduplicate candidates while preserving first-occurrence order.
func TestArrayContainmentPositiveDeduplication(t *testing.T) {
	for _, tc := range []struct {
		name     string
		operator expressions.LogicalOperator
		target   fu.BuiltInFunctionName
	}{
		{"contains any", expressions.Or, fu.BuiltInArrayContainsAny},
		{"contains all", expressions.And, fu.BuiltInArrayContainsAll},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evaluations := 0
			ctx := containmentContext(semantics.Int64Type, &evaluations)
			array := semantics.NewArrayType(semantics.Int64Type, false)
			reference := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 201, DataType: array.Kind(), ElementType: semantics.Int64Type.Kind()}, array, "array")
			contains := func(n int64) *expressions.CallExpression {
				return containmentCall(t, ctx, reference, semantics.NewInteger(semantics.Int64Type, n), fu.BuiltInArrayContains)
			}
			multi := func(ns ...int64) *expressions.CallExpression {
				values := make([]*semantics.Value, len(ns))
				for i, n := range ns {
					values[i] = semantics.NewInteger(semantics.Int64Type, n)
				}
				return containmentCall(t, ctx, reference, semantics.NewArray(semantics.NewArrayType(semantics.Int64Type, false), values), tc.target)
			}
			root := flattenLogical(t, tc.operator, contains(2), multi(2, 1), contains(1))
			result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewArrayContainmentGroupingRewriter()).Rewrite(root, struct{}{})
			require.NoError(t, err)
			merged := result.(*expressions.CallExpression)
			require.Equal(t, tc.target, builtInName(t, merged))
			require.Equal(t, []int64{2, 1}, integerCandidates(t, merged))
			require.Zero(t, evaluations)
		})
	}
}

// Floating dedup canonicalizes signed zero for both widths while retaining the first payload.
func TestArrayContainmentPositiveSignedZero(t *testing.T) {
	for _, element := range []*semantics.Type{semantics.Float32Type, semantics.Float64Type} {
		evaluations := 0
		ctx := containmentContext(element, &evaluations)
		array := semantics.NewArrayType(element, false)
		reference := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 201, DataType: array.Kind(), ElementType: element.Kind()}, array, "array")
		contains := func(value *semantics.Value) *expressions.CallExpression {
			return containmentCall(t, ctx, reference, value, fu.BuiltInArrayContains)
		}
		negativeZero := semantics.NewFloat(element, math.Copysign(0, -1))
		root := flattenLogical(t, expressions.Or,
			contains(negativeZero),
			contains(semantics.NewFloat(element, 0)),
			contains(semantics.NewFloat(element, 1)),
		)
		result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewArrayContainmentGroupingRewriter()).Rewrite(root, struct{}{})
		require.NoError(t, err)
		merged := result.(*expressions.CallExpression)
		require.Equal(t, fu.BuiltInArrayContainsAny, builtInName(t, merged))
		values := merged.ChildAt(1).(*expressions.LiteralExpression).Value().Elements()
		require.Len(t, values, 2)
		require.True(t, math.Signbit(values[0].Float()))
		require.Equal(t, 1.0, values[1].Float())
		require.Zero(t, evaluations)
	}
}

// A single source does not form a group.
func TestArrayContainmentPositiveSingleSource(t *testing.T) {
	evaluations := 0
	ctx := containmentContext(semantics.Int64Type, &evaluations)
	array := semantics.NewArrayType(semantics.Int64Type, false)
	reference := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 201, DataType: array.Kind(), ElementType: semantics.Int64Type.Kind()}, array, "array")
	single := containmentCall(t, ctx, reference, semantics.NewInteger(semantics.Int64Type, 1), fu.BuiltInArrayContains)
	flag := expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}, semantics.BoolType, "flag")
	root := flattenLogical(t, expressions.Or, single, flag)
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewArrayContainmentGroupingRewriter()).Rewrite(root, struct{}{})
	require.NoError(t, err)
	require.Same(t, root, result)
	require.Zero(t, evaluations)
}

// Positive and negated kinds group independently in a single AND pass.
func TestArrayContainmentMixedGrouping(t *testing.T) {
	evaluations := 0
	ctx := containmentContext(semantics.Int64Type, &evaluations)
	array := semantics.NewArrayType(semantics.Int64Type, false)
	reference := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 201, DataType: array.Kind(), ElementType: semantics.Int64Type.Kind()}, array, "array")
	root := flattenLogical(t, expressions.And,
		containmentCall(t, ctx, reference, semantics.NewInteger(semantics.Int64Type, 1), fu.BuiltInArrayContains),
		exclusion(t, ctx, reference, semantics.NewInteger(semantics.Int64Type, 3), false),
		containmentCall(t, ctx, reference, semantics.NewInteger(semantics.Int64Type, 2), fu.BuiltInArrayContains),
		exclusion(t, ctx, reference, semantics.NewInteger(semantics.Int64Type, 4), false),
	)
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewArrayContainmentGroupingRewriter()).Rewrite(root, struct{}{})
	require.NoError(t, err)
	require.Equal(t, 2, result.ChildCount())
	mergedPositive := result.ChildAt(0).(*expressions.CallExpression)
	require.Equal(t, fu.BuiltInArrayContainsAll, builtInName(t, mergedPositive))
	require.Equal(t, []int64{1, 2}, integerCandidates(t, mergedPositive))
	mergedNegative := result.ChildAt(1).(*expressions.LogicalExpression)
	require.Equal(t, expressions.Not, mergedNegative.Operator())
	negatedCall := mergedNegative.ChildAt(0).(*expressions.CallExpression)
	require.Equal(t, fu.BuiltInArrayContainsAny, builtInName(t, negatedCall))
	require.Equal(t, []int64{3, 4}, integerCandidates(t, negatedCall))
	require.Zero(t, evaluations)
}
