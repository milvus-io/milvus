package context

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Verify copied registrations, shared catalog identities and lookup independent of evaluator availability.
func TestFunctionContext(t *testing.T) {
	definition := catalogDeclaration("n")
	unary := functions.DeclarationFromMetadata(functionutils.NewFunctionName("test", "negate"), functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{semantics.Int64Type}, semantics.Int64Type), "", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Some(functionutils.Negate), []functionutils.NullPolicy{functionutils.PropagateNull}))
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{definition, unary})
	registrations := []ImplementationRegistration{{definition.Name, catalogDeclaration("m").Signature, func(args []*semantics.Value) (*semantics.Value, error) {
		return semantics.NewBool(semantics.BoolType, args[0].VarChar() == args[1].VarChar()), nil
	}}}
	context := NewFunctionContext(catalog, registrations)
	registrations[0].Implementation = nil
	unavailable := NewFunctionContext(catalog, nil)
	for _, bound := range []uint64{32, 64} {
		text := semantics.NewVarCharType(&bound, false)
		handle, err := context.LookupBuiltInFunction("text_equal", []*semantics.Type{text, text})
		require.NoError(t, err)
		same, err := unavailable.ComparisonFunction(functionutils.Equal, text, text)
		require.NoError(t, err)
		require.True(t, handle.Equal(same))
		require.True(t, context.IsComparisonFunction(handle))
		require.False(t, context.IsArithmeticFunction(handle))
		metadata, err := context.Metadata(handle)
		require.NoError(t, err)
		require.Same(t, handle.Signature(), metadata.Signature())
		args := []*semantics.Value{semantics.NewVarChar(text, "x"), semantics.NewVarChar(text, "x")}
		result, err := context.Evaluate(handle, args)
		require.NoError(t, err)
		require.True(t, result.Bool())
		_, err = unavailable.Evaluate(handle, args)
		requireEvaluationCategory(t, err, EvaluationUnavailable)
		foreign := NewFunctionContext(NewFunctionCatalog([]declarations.FunctionDeclaration{definition}), nil)
		_, err = foreign.Evaluate(handle, args)
		var ownership *CatalogError
		require.ErrorAs(t, err, &ownership)
		require.Equal(t, IncompatibleHandle, ownership.Category())
	}
	handle, err := context.ArithmeticFunction(functionutils.Negate, []*semantics.Type{semantics.Int64Type})
	require.NoError(t, err)
	require.True(t, context.IsArithmeticFunction(handle))
	require.False(t, context.IsComparisonFunction(handle))
}

// Verify registration contracts reject absent declarations, nil callbacks and alpha-equivalent duplicates.
func TestFunctionContextAssertions(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("requires debug assertions")
	}
	d := catalogDeclaration("n")
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{d})
	callback := func([]*semantics.Value) (*semantics.Value, error) { return nil, nil }
	valid := ImplementationRegistration{d.Name, d.Signature, callback}
	for _, registrations := range [][]ImplementationRegistration{
		{{d.Name, nil, callback}},
		{{d.Name, d.Signature, nil}},
		{{functionutils.NewFunctionName("test", "missing"), d.Signature, callback}},
		{valid, {d.Name, catalogDeclaration("m").Signature, callback}},
	} {
		require.Panics(t, func() { NewFunctionContext(catalog, registrations) })
	}
	require.Panics(t, func() { NewFunctionContext(nil, nil) })
}

func requireEvaluationCategory(t *testing.T, err error, category EvaluationErrorCategory) {
	t.Helper()
	var failure *EvaluationError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, category, failure.Category())
}

func evaluationDefinition(arguments []*semantics.Type, result *semantics.Type, policies []functionutils.NullPolicy) declarations.FunctionDeclaration {
	return functions.DeclarationFromMetadata(functionutils.NewFunctionName("test", "evaluate"), functions.NewFunctionMetadata(functions.NewFunctionSignature(arguments, result), "", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Optional[functionutils.OperatorType]{}, policies))
}

// Verify full validation precedes propagation, which in turn precedes availability and dispatch.
func TestEvaluationNullOrder(t *testing.T) {
	d := evaluationDefinition([]*semantics.Type{semantics.Int64Type, semantics.Int64Type}, semantics.BoolType, []functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull})
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{d})
	handle, err := catalog.LookupFunction(d.Name, []*semantics.Type{semantics.Int64TypeNullable, semantics.Int64Type})
	require.NoError(t, err)
	calls := 0
	callback := func(args []*semantics.Value) (*semantics.Value, error) {
		calls++
		require.True(t, semantics.Int64Type.Equal(args[0].Type()))
		// Mutating the private slice cannot alter caller storage.
		args[0] = semantics.NewInteger(semantics.Int64Type, 99)
		return semantics.NewBool(semantics.BoolType, true), nil
	}
	context := NewFunctionContext(catalog, []ImplementationRegistration{{d.Name, d.Signature, callback}})
	args := []*semantics.Value{semantics.NewNull(semantics.Int64TypeNullable), semantics.NewInteger(semantics.Int64Type, 1)}
	for _, c := range []*FunctionContext{context, NewFunctionContext(catalog, nil)} {
		result, err := c.Evaluate(handle, args)
		require.NoError(t, err)
		require.True(t, result.IsNull())
		require.True(t, result.Type().Equal(semantics.BoolTypeNullable))
		_, err = c.Evaluate(handle, []*semantics.Value{args[0], semantics.NewBool(semantics.BoolType, true)})
		requireEvaluationCategory(t, err, EvaluationContractViolation)
	}
	require.Zero(t, calls)
	args[0] = semantics.NewInteger(semantics.Int64TypeNullable, 7)
	original := args[0]
	result, err := context.Evaluate(handle, args)
	require.NoError(t, err)
	require.True(t, result.Type().Equal(semantics.BoolTypeNullable))
	require.Same(t, original, args[0])
	require.Equal(t, 1, calls)
	_, err = context.Evaluate(handle, nil)
	requireEvaluationCategory(t, err, EvaluationContractViolation)
}

// Verify PassNull, generic result construction, zero arity and exact nested-domain checking.
func TestEvaluationDomains(t *testing.T) {
	pass := evaluationDefinition([]*semantics.Type{semantics.Int64TypeNullable}, semantics.BoolType, []functionutils.NullPolicy{functionutils.PassNull})
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{pass})
	context := NewFunctionContext(catalog, []ImplementationRegistration{{pass.Name, pass.Signature, func(args []*semantics.Value) (*semantics.Value, error) {
		require.True(t, args[0].IsNull())
		return semantics.NewBool(semantics.BoolType, true), nil
	}}})
	handle, err := catalog.LookupFunction(pass.Name, []*semantics.Type{semantics.Int64TypeNullable})
	require.NoError(t, err)
	result, err := context.Evaluate(handle, []*semantics.Value{semantics.NewNull(semantics.Int64TypeNullable)})
	require.NoError(t, err)
	require.False(t, result.Type().Nullable())
	text := declarations.NewParameterizedTypeSignature(semantics.NewVarCharType(nil, false), []declarations.TypeSignatureParameter{declarations.VariableParameter("n")}, false)
	generic := declarations.NewFunctionDeclaration(functionutils.NewFunctionName("test", "identity"), declarations.NewDeclarationSignature([]*declarations.TypeSignature{text}, text), "", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Optional[functionutils.OperatorType]{}, []functionutils.NullPolicy{functionutils.PropagateNull})
	catalog = NewFunctionCatalog([]declarations.FunctionDeclaration{generic})
	context = NewFunctionContext(catalog, []ImplementationRegistration{{generic.Name, generic.Signature, func(args []*semantics.Value) (*semantics.Value, error) { return args[0], nil }}})
	for _, bound := range []uint64{32, 64} {
		typ := semantics.NewVarCharType(&bound, true)
		handle, err = catalog.LookupFunction(generic.Name, []*semantics.Type{typ})
		require.NoError(t, err)
		value := semantics.NewVarChar(typ, "x")
		result, err = context.Evaluate(handle, []*semantics.Value{value})
		require.NoError(t, err)
		require.True(t, result.Equal(value))
	}
	zero := evaluationDefinition(nil, semantics.BoolTypeNullable, nil)
	catalog = NewFunctionCatalog([]declarations.FunctionDeclaration{zero})
	context = NewFunctionContext(catalog, []ImplementationRegistration{{zero.Name, zero.Signature, func([]*semantics.Value) (*semantics.Value, error) {
		return semantics.NewNull(semantics.BoolTypeNullable), nil
	}}})
	handle, err = catalog.LookupFunction(zero.Name, nil)
	require.NoError(t, err)
	result, err = context.Evaluate(handle, nil)
	require.NoError(t, err)
	require.True(t, result.IsNull())
	for _, policy := range []functionutils.NullPolicy{functionutils.NullPolicyUnspecified, functionutils.PropagateNull} {
		array := semantics.NewArrayType(semantics.Int64Type, false)
		d := evaluationDefinition([]*semantics.Type{array}, semantics.BoolType, []functionutils.NullPolicy{policy})
		catalog = NewFunctionCatalog([]declarations.FunctionDeclaration{d})
		context = NewFunctionContext(catalog, nil)
		handle, err = catalog.LookupFunction(d.Name, []*semantics.Type{array})
		require.NoError(t, err)
		_, err = context.Evaluate(handle, []*semantics.Value{semantics.NewArray(semantics.NewArrayType(semantics.Int64TypeNullable, false), nil)})
		requireEvaluationCategory(t, err, EvaluationContractViolation)
		if policy == functionutils.NullPolicyUnspecified {
			_, err = context.Evaluate(handle, []*semantics.Value{semantics.NewNull(array.WithNullability(true))})
			requireEvaluationCategory(t, err, EvaluationContractViolation)
		}
	}
}

// Verify callback failure categories and causes survive, and invalid results never become synthetic NULLs.
func TestEvaluationFailures(t *testing.T) {
	d := evaluationDefinition(nil, semantics.BoolType, nil)
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{d})
	handle, err := catalog.LookupFunction(d.Name, nil)
	require.NoError(t, err)
	cause := merr.WrapErrServiceInternalMsg("callback failed")
	disallowed := NewEvaluationError(EvaluationDisallowed, cause)
	for _, tc := range []struct {
		result   *semantics.Value
		err      error
		category EvaluationErrorCategory
	}{
		{nil, nil, EvaluationContractViolation},
		{semantics.NewInteger(semantics.Int64Type, 1), nil, EvaluationContractViolation},
		{semantics.NewBool(semantics.BoolTypeNullable, true), nil, EvaluationContractViolation},
		{semantics.NewBool(semantics.BoolType, true), cause, EvaluationFailure},
		{nil, disallowed, EvaluationDisallowed},
	} {
		context := NewFunctionContext(catalog, []ImplementationRegistration{{d.Name, d.Signature, func([]*semantics.Value) (*semantics.Value, error) { return tc.result, tc.err }}})
		result, err := context.Evaluate(handle, nil)
		require.Nil(t, result)
		requireEvaluationCategory(t, err, tc.category)
		if tc.err != nil {
			require.ErrorIs(t, err, cause)
		}
		if tc.err == disallowed {
			require.Same(t, disallowed, err)
		}
	}
}

// Named lookup preserves generic bindings and catalog failures without registered evaluators.
func TestFunctionContextNamedLookup(t *testing.T) {
	definition := catalogDeclaration("n")
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{definition})
	context := NewFunctionContext(catalog, nil)
	for _, bound := range []uint64{32, 64} {
		text := semantics.NewVarCharType(&bound, false)
		arguments := []*semantics.Type{text, text}
		handle, err := context.LookupFunction(definition.Name, arguments)
		require.NoError(t, err)
		expected, err := catalog.LookupFunction(definition.Name, arguments)
		require.NoError(t, err)
		require.True(t, handle.Equal(expected))
		require.True(t, handle.Signature().ArgumentTypeAt(0).Equal(text))
	}
	handle, err := context.LookupFunction(functionutils.NewFunctionName("test", "missing"), nil)
	require.Nil(t, handle)
	var failure *CatalogError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, UnsupportedLookup, failure.Category())

	bound := uint64(32)
	text := semantics.NewVarCharType(&bound, false)
	arguments := []*semantics.Type{text, text}
	fixed := functions.DeclarationFromMetadata(definition.Name, functions.NewFunctionMetadata(
		functions.NewFunctionSignature(arguments, semantics.BoolType), "fixed", definition.BuiltInName, definition.Operator, definition.NullPolicies))
	context = NewFunctionContext(NewFunctionCatalog([]declarations.FunctionDeclaration{definition, fixed}), nil)
	handle, err = context.LookupFunction(definition.Name, arguments)
	require.Nil(t, handle)
	require.ErrorAs(t, err, &failure)
	require.Equal(t, AmbiguousLookup, failure.Category())
}
