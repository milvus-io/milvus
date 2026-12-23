package scoped_contextual_rewriter

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/interpreter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestScopedInPredicateAdmissionAllocation(t *testing.T) {
	bound := uint64(64)
	fieldType := semantics.NewVarCharType(&bound, true)
	reference := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: fieldType.Kind(), Nullable: true}, fieldType, "text")
	children := []expressions.Expression{reference}
	for i := 0; i < 12; i++ {
		typ := semantics.NewVarCharType(&bound, false)
		children = append(children, expressions.NewLiteralExpression(semantics.NewVarChar(typ, "value")))
	}
	single := expressions.NewSpecialFormExpression(expressions.In, children[:2])
	multiple := expressions.NewSpecialFormExpression(expressions.In, children)
	rule := NewScopedContextualRewriter(runtime.SharedFunctionContext())
	for _, node := range []*expressions.SpecialFormExpression{single, multiple} {
		ok, err := rule.isOmittable(node)
		require.NoError(t, err)
		require.True(t, ok)
	}
	var ok bool
	var err error
	one := testing.AllocsPerRun(30, func() { ok, err = rule.isOmittable(single) })
	require.NoError(t, err)
	require.True(t, ok)
	many := testing.AllocsPerRun(30, func() { ok, err = rule.isOmittable(multiple) })
	require.NoError(t, err)
	require.True(t, ok)
	require.LessOrEqual(t, many, one+2, "homogeneous candidates should not require repeated equality binding")

	replacement := expressions.NewLiteralExpression(semantics.NewVarChar(semantics.NewVarCharType(&bound, false), "other"))
	singleChildren := single.Children()
	singleChildren[1] = replacement
	multipleChildren := multiple.Children()
	multipleChildren[1] = replacement
	for _, input := range []struct {
		node     *expressions.SpecialFormExpression
		children []expressions.Expression
	}{{single, singleChildren}, {multiple, multipleChildren}} {
		ok, err := areScopedChildrenReplaceable(rule.context, input.node, input.children)
		require.NoError(t, err)
		require.True(t, ok)
	}
	one = testing.AllocsPerRun(30, func() { ok, err = areScopedChildrenReplaceable(rule.context, single, singleChildren) })
	require.NoError(t, err)
	require.True(t, ok)
	many = testing.AllocsPerRun(30, func() { ok, err = areScopedChildrenReplaceable(rule.context, multiple, multipleChildren) })
	require.NoError(t, err)
	require.True(t, ok)
	require.LessOrEqual(t, many, one+2, "replacement admission should not rebind homogeneous candidates")
}

func TestComparisonAdmissionReuse(t *testing.T) {
	bound := uint64(64)
	fieldType := semantics.NewVarCharType(&bound, true)
	reference := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: fieldType.Kind(), Nullable: true}, fieldType, "text")
	literal := expressions.NewLiteralExpression(semantics.NewVarChar(semantics.NewVarCharType(&bound, false), "value"))
	inPredicate := expressions.NewSpecialFormExpression(expressions.In, []expressions.Expression{reference, literal})
	rule := NewScopedContextualRewriter(runtime.SharedFunctionContext())
	ok, err := rule.isOmittable(inPredicate)
	require.NoError(t, err)
	require.True(t, ok)

	admission := rule.extractor.ComparisonAdmission()
	var admitted bool
	allocs := testing.AllocsPerRun(100, func() {
		admitted, err = admission.Check(rule.context, fu.Equal, reference.Type(), literal.Type())
	})
	require.NoError(t, err)
	require.True(t, admitted)
	require.LessOrEqual(t, allocs, 1.0, "cached comparison admission must not rebind the same operator and Type pair")

	// The memo generalizes across comparison operators: an ordered operator admits an Int64 pair
	// while a second lookup of the same operator and Type pair stays cached.
	admitted, err = admission.Check(rule.context, fu.LessThan, semantics.Int64Type, semantics.Int64Type)
	require.NoError(t, err)
	require.True(t, admitted)
	allocs = testing.AllocsPerRun(100, func() {
		admitted, err = admission.Check(rule.context, fu.LessThan, semantics.Int64Type, semantics.Int64Type)
	})
	require.NoError(t, err)
	require.True(t, admitted)
	require.LessOrEqual(t, allocs, 1.0, "cached comparison admission must generalize to ordered operators")
}

func TestScopedInPredicateOmissionErrorsAndShape(t *testing.T) {
	reference := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: semantics.Int64Type.Kind()}, semantics.Int64Type, "x")
	one := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	two := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 2))
	inPredicate := expressions.NewSpecialFormExpression(expressions.In, []expressions.Expression{reference, one, two})
	metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{semantics.Int64Type, semantics.Int64Type}, semantics.BoolType),
		"eq", utils.Optional[fu.BuiltInFunctionName]{}, utils.Some(fu.Equal), []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull})
	declaration := functions.DeclarationFromMetadata(fu.NewFunctionName("test", "eq"), metadata)
	duplicate := declaration
	duplicate.Name = fu.NewFunctionName("test", "other_eq")
	changed := inPredicate.Children()
	changed[1] = two
	for _, tc := range []struct {
		declarations []declarations.FunctionDeclaration
		category     fc.CatalogErrorCategory
	}{
		{nil, fc.UnsupportedLookup},
		{[]declarations.FunctionDeclaration{declaration, duplicate}, fc.AmbiguousLookup},
	} {
		rule := NewScopedContextualRewriter(fc.NewFunctionContext(fc.NewFunctionCatalog(tc.declarations), nil))
		ok, err := rule.isOmittable(inPredicate)
		require.False(t, ok)
		var failure *fc.CatalogError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, tc.category, failure.Category())
		ok, err = areScopedChildrenReplaceable(rule.context, inPredicate, changed)
		require.False(t, ok)
		require.ErrorAs(t, err, &failure)
		require.Equal(t, tc.category, failure.Category())
		require.ErrorContains(t, err, "IN candidate 0 equality")
	}
	custom := declaration
	custom.NullPolicies = []fu.NullPolicy{fu.PropagateNull, fu.NullPolicyUnspecified}
	rule := NewScopedContextualRewriter(fc.NewFunctionContext(fc.NewFunctionCatalog([]declarations.FunctionDeclaration{custom}), nil))
	ok, err := rule.isOmittable(inPredicate)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = areScopedChildrenReplaceable(rule.context, inPredicate, changed)
	require.NoError(t, err)
	require.False(t, ok)
	rule = NewScopedContextualRewriter(fc.NewFunctionContext(fc.NewFunctionCatalog(nil), nil))
	nullable := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64TypeNullable, 1))
	for _, node := range []*expressions.SpecialFormExpression{
		expressions.NewSpecialFormExpression(expressions.In, []expressions.Expression{reference}),
		expressions.NewSpecialFormExpression(expressions.In, []expressions.Expression{reference, one, nullable}),
		expressions.NewSpecialFormExpression(expressions.In, []expressions.Expression{reference, one, reference}),
	} {
		ok, err := rule.isOmittable(node)
		require.NoError(t, err)
		require.False(t, ok)
	}
}

func contextualCall(t *testing.T, operator utils.Optional[fu.OperatorType], builtin utils.Optional[fu.BuiltInFunctionName], result *semantics.Type, policies []fu.NullPolicy, calls *int, args ...expressions.Expression) *expressions.CallExpression {
	t.Helper()
	types := make([]*semantics.Type, len(args))
	for i, arg := range args {
		types[i] = arg.Type()
	}
	metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature(types, result), "contextual", builtin, operator, policies)
	ctx := cleanupContext(metadata, calls)
	handle, err := ctx.LookupFunction(fu.NewFunctionName("cleanup", "function"), types)
	require.NoError(t, err)
	call, err := expressions.NewCallExpression(ctx, handle, args)
	require.NoError(t, err)
	return call
}

// Changing a supported parent retains failing siblings; an arbitrary parent cannot consume a conditional replacement.
func TestContextualChangedChildrenRetainFailures(t *testing.T) {
	calls := 0
	failure := merr.WrapErrServiceInternalMsg("retained failure")
	failing := foldingCall(t, semantics.BoolType, func([]*semantics.Value) (*semantics.Value, error) { calls++; return nil, failure })
	yes := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	no := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, false))
	folded := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{yes, no})
	comparison := contextualCall(t, utils.Some(fu.Equal), utils.Optional[fu.BuiltInFunctionName]{}, semantics.BoolType, []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull}, &calls, folded, failing)
	context := comparison.Context()
	for _, source := range []expressions.Expression{
		expressions.NewLogicalExpression(expressions.And, []expressions.Expression{folded, failing}), comparison,
	} {
		proposed := []expressions.Expression{no, failing}
		admitted, err := areScopedChildrenReplaceable(context, source, proposed)
		require.NoError(t, err)
		require.True(t, admitted)
		before := calls
		rebuilt, err := source.WithChildren(proposed)
		require.NoError(t, err)
		require.Same(t, failing, rebuilt.ChildAt(1))
		require.Equal(t, before, calls)
		for _, node := range []expressions.Expression{source, rebuilt} {
			_, err := interpreter.NewExpressionInterpreter().Evaluate(node, missingFoldingInput)
			require.ErrorIs(t, err, failure)
		}
		require.Equal(t, before+2, calls)
	}
	arbitrary := foldingCall(t, semantics.BoolType, nil, folded)
	admitted, err := areScopedChildrenReplaceable(context, arbitrary, []expressions.Expression{no})
	require.NoError(t, err)
	require.False(t, admitted)
	arithmetic := contextualCall(t, utils.Some(fu.Add), utils.Optional[fu.BuiltInFunctionName]{}, semantics.Int64Type, []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull}, &calls,
		expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1)), expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 2)))
	admitted, err = areScopedChildrenReplaceable(context, arithmetic, []expressions.Expression{arithmetic.ChildAt(1), arithmetic.ChildAt(1)})
	require.NoError(t, err)
	require.False(t, admitted)
}

// Original and proposed candidate shapes must both qualify; retained opaque targets need not be omittable.
func TestContextualChangedChildrenShapes(t *testing.T) {
	calls := 0
	one := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	two := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 2))
	opaque := expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: "opaque"}}}, semantics.Int64Type, "opaque")
	eq := contextualCall(t, utils.Some(fu.Equal), utils.Optional[fu.BuiltInFunctionName]{}, semantics.BoolType, []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull}, &calls, one, one)
	context := eq.Context()
	arrayType := semantics.NewArrayType(semantics.Int64Type, false)
	list := expressions.NewLiteralExpression(semantics.NewArray(arrayType, []*semantics.Value{one.Value()}))
	empty := expressions.NewLiteralExpression(semantics.NewArray(arrayType, nil))
	dynamic := expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: "opaque"}}}, arrayType, "dynamic list")
	any := contextualCall(t, utils.Optional[fu.OperatorType]{}, utils.Some(fu.BuiltInArrayContainsAny), semantics.BoolType, []fu.NullPolicy{fu.PropagateNull, fu.NullPolicyUnspecified}, &calls, list, list)
	dynamicAny, err := any.WithChildren([]expressions.Expression{list, dynamic})
	require.NoError(t, err)
	in := func(a, b expressions.Expression) expressions.Expression {
		return expressions.NewSpecialFormExpression(expressions.In, []expressions.Expression{a, b})
	}
	for _, tc := range []struct {
		source   expressions.Expression
		children []expressions.Expression
		want     bool
	}{
		{in(opaque, one), []expressions.Expression{opaque, two}, true},
		{in(opaque, one), []expressions.Expression{opaque, opaque}, false},
		{in(opaque, opaque), []expressions.Expression{opaque, one}, false},
		{any, []expressions.Expression{list, empty}, true},
		{any, []expressions.Expression{list, dynamic}, false},
		{dynamicAny, []expressions.Expression{list, list}, false},
		{expressions.NewSpecialFormExpression(expressions.IsNull, []expressions.Expression{one}), []expressions.Expression{two}, false},
	} {
		before := tc.source.String()
		got, err := areScopedChildrenReplaceable(context, tc.source, tc.children)
		require.NoError(t, err)
		require.Equal(t, tc.want, got)
		require.Equal(t, before, tc.source.String())
	}
	for _, children := range [][]expressions.Expression{{one}, {one, expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64TypeNullable, 1))}} {
		ok, err := areScopedChildrenReplaceable(context, in(one, one), children)
		require.False(t, ok)
		var failure *rewriter.RewriteError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, rewriter.InvalidReplacement, failure.Category())
	}
	// Unchanged children avoid metadata queries; changed children preserve stale-handle failures.
	ctx := eq.Context()
	saved := *ctx
	defer func() { *ctx = saved }()
	*ctx = *fc.NewFunctionContext(fc.NewFunctionCatalog(nil), nil)
	ok, err := areScopedChildrenReplaceable(context, eq, eq.Children())
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = areScopedChildrenReplaceable(context, eq, []expressions.Expression{two, one})
	require.False(t, ok)
	var catalog *fc.CatalogError
	require.ErrorAs(t, err, &catalog)
	require.Equal(t, fc.IncompatibleHandle, catalog.Category())
	ok, err = areScopedChildrenReplaceable(context, in(opaque, one), []expressions.Expression{opaque, two})
	require.False(t, ok)
	require.ErrorAs(t, err, &catalog)
	require.Equal(t, fc.UnsupportedLookup, catalog.Category())
	require.Zero(t, calls)
}

func cleanupContext(metadata *functions.FunctionMetadata, calls *int) *fc.FunctionContext {
	name := fu.NewFunctionName("cleanup", "function")
	declaration := functions.DeclarationFromMetadata(name, metadata)
	return fc.NewFunctionContext(fc.NewFunctionCatalog([]declarations.FunctionDeclaration{declaration}), []fc.ImplementationRegistration{{
		Name: name, Signature: declaration.Signature,
		Implementation: func([]*semantics.Value) (*semantics.Value, error) {
			*calls++
			return semantics.NewBool(semantics.BoolType, true), nil
		},
	}})
}

type foldingEnvironment func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error)

func (f foldingEnvironment) Lookup(reference *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
	return f(reference)
}

var missingFoldingInput = foldingEnvironment(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
	return utils.Optional[*semantics.Value]{}, nil
})

func foldingCall(t *testing.T, typ *semantics.Type, implementation fc.FunctionImplementation, args ...expressions.Expression) *expressions.CallExpression {
	t.Helper()
	types := make([]*semantics.Type, len(args))
	policies := make([]fu.NullPolicy, len(args))
	for i, arg := range args {
		types[i] = arg.Type()
		policies[i] = fu.PropagateNull
	}
	metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature(types, typ), "fold", utils.Optional[fu.BuiltInFunctionName]{}, utils.Optional[fu.OperatorType]{}, policies)
	name := fu.NewFunctionName("fold", "function")
	declaration := functions.DeclarationFromMetadata(name, metadata)
	var registrations []fc.ImplementationRegistration
	if implementation != nil {
		registrations = []fc.ImplementationRegistration{{Name: name, Signature: declaration.Signature, Implementation: implementation}}
	}
	ctx := fc.NewFunctionContext(fc.NewFunctionCatalog([]declarations.FunctionDeclaration{declaration}), registrations)
	handle, err := ctx.LookupFunction(name, types)
	require.NoError(t, err)
	call, err := expressions.NewCallExpression(ctx, handle, args)
	require.NoError(t, err)
	return call
}

func TestContextualArrayElementTypes(t *testing.T) {
	for _, value := range []*semantics.Value{
		semantics.NewBool(semantics.BoolType, true),
		semantics.NewFloat(semantics.Float64Type, 1.5),
		semantics.NewVarChar(semantics.NewVarCharType(nil, false), "a"),
	} {
		for _, builtin := range []fu.BuiltInFunctionName{fu.BuiltInArrayContains, fu.BuiltInArrayContainsAny} {
			t.Run(value.Type().String()+"/"+string(builtin), func(t *testing.T) {
				array := semantics.NewArrayType(value.Type(), false)
				input := expressions.NewLiteralExpression(semantics.NewArray(array, []*semantics.Value{value}))
				replacement := expressions.NewLiteralExpression(semantics.NewArray(array, nil))
				candidate := expressions.NewLiteralExpression(value)
				if builtin == fu.BuiltInArrayContainsAny {
					candidate = input
				}
				calls := 0
				call := contextualCall(t, utils.Optional[fu.OperatorType]{}, utils.Some(builtin), semantics.BoolType, []fu.NullPolicy{fu.PropagateNull, fu.NullPolicyUnspecified}, &calls, input, candidate)
				admitted, err := areScopedChildrenReplaceable(call.Context(), call, []expressions.Expression{replacement, candidate})
				require.NoError(t, err)
				require.True(t, admitted)
				require.Zero(t, calls)
			})
		}
	}
}

func TestMatchChildReplacementAdmission(t *testing.T) {
	yes := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	no := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, false))
	context := fc.NewFunctionContext(fc.NewFunctionCatalog(nil), nil)
	source := expressions.NewMatchExpression(&planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items"}}}, yes, new(expressions.FieldScopeId))
	admitted, err := areScopedChildrenReplaceable(context, source, []expressions.Expression{no})
	require.NoError(t, err)
	require.True(t, admitted)
	for _, children := range [][]expressions.Expression{nil, {expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolTypeNullable, false))}} {
		admitted, err = areScopedChildrenReplaceable(context, source, children)
		require.Error(t, err)
		require.False(t, admitted)
	}
}
