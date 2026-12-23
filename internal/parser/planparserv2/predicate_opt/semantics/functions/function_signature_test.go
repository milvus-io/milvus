package functions

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Verify descriptors are shared exactly while input and output slices cannot mutate the signature.
func TestFunctionSignatureOwnership(t *testing.T) {
	bound := uint64(32)
	text := semantics.NewVarCharType(&bound, true)
	array := semantics.NewArrayType(semantics.Int8TypeNullable, false)
	arguments := []*semantics.Type{text, array}
	signature := NewFunctionSignature(arguments, semantics.BoolTypeNullable)
	arguments[0] = semantics.Int64Type
	view := signature.ArgumentTypes()
	require.Equal(t, 2, signature.ArgumentCount())
	require.Same(t, text, view[0])
	require.Same(t, array, view[1])
	view[1] = semantics.BoolType
	require.Same(t, text, signature.ArgumentTypeAt(0))
	require.Same(t, array, signature.ArgumentTypeAt(1))
	require.Same(t, semantics.BoolTypeNullable, signature.ResultType())
}

// Verify both empty argument representations support zero-argument calls.
func TestFunctionSignatureZeroArity(t *testing.T) {
	for _, arguments := range [][]*semantics.Type{nil, {}} {
		signature := NewFunctionSignature(arguments, semantics.BoolType)
		require.Zero(t, signature.ArgumentCount())
		require.Empty(t, signature.ArgumentTypes())
		require.Same(t, semantics.BoolType, signature.ResultType())
	}
}

// Verify debug construction rejects missing Types before publishing a signature.
func TestFunctionSignatureAssertions(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("requires debug assertions")
	}
	require.PanicsWithValue(t, "predicate_opt: expected a result Type", func() {
		NewFunctionSignature(nil, nil)
	})
	require.PanicsWithValue(t, "predicate_opt: expected an argument Type", func() {
		NewFunctionSignature([]*semantics.Type{nil}, semantics.BoolType)
	})
}

// Verify conversion retains exact concrete Types, including nested and result nullability.
func TestDeclarationFromSignature(t *testing.T) {
	array := semantics.NewArrayType(semantics.Int8TypeNullable, true)
	for _, args := range [][]*semantics.Type{nil, {array}} {
		signature := NewFunctionSignature(args, semantics.BoolTypeNullable)
		declaration := DeclarationFromSignature(signature)
		require.Equal(t, signature.ArgumentCount(), declaration.ArgumentCount())
		require.Same(t, signature.ResultType(), declaration.Result().Type())
		for i, arg := range args {
			require.Same(t, arg, declaration.ArgumentAt(i).Type())
		}
	}
}

// Verify substitution produces implementation Types without adopting actual outer nullability.
func TestBindDeclarationSignature(t *testing.T) {
	text := declarations.NewParameterizedTypeSignature(semantics.NewVarCharType(nil, false), []declarations.TypeSignatureParameter{declarations.VariableParameter("n")}, false)
	declaration := declarations.NewDeclarationSignature([]*declarations.TypeSignature{text}, text)
	limit := uint64(32)
	actual := semantics.NewVarCharType(&limit, true)
	signature, err := BindDeclarationSignature(declaration, []*semantics.Type{actual})
	require.NoError(t, err)
	require.True(t, signature.ArgumentTypeAt(0).Equal(actual.WithNullability(false)))
	require.True(t, signature.ResultType().Equal(actual.WithNullability(false)))
	require.True(t, actual.Nullable())
	fixed := NewFunctionSignature(nil, semantics.BoolTypeNullable)
	signature, err = BindDeclarationSignature(DeclarationFromSignature(fixed), nil)
	require.NoError(t, err)
	require.Zero(t, signature.ArgumentCount())
	require.Same(t, fixed.ResultType(), signature.ResultType())
}

// Verify failed argument lookup reports an unsupported declaration binding.
func TestDeclarationBindingErrors(t *testing.T) {
	fixed := declarations.NewConcreteTypeSignature(semantics.BoolType)
	declaration := declarations.NewDeclarationSignature([]*declarations.TypeSignature{fixed}, fixed)
	signature, err := BindDeclarationSignature(declaration, []*semantics.Type{semantics.Int64Type})
	require.Nil(t, signature)
	var bindingError *DeclarationBindingError
	require.ErrorAs(t, err, &bindingError)
	require.True(t, bindingError.Unsupported())
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
}

// Candidate misses are cheap absence, while successful generic binding keeps the declaration's nullability.
func TestProbeDeclarationBinding(t *testing.T) {
	text := declarations.NewParameterizedTypeSignature(semantics.NewVarCharType(nil, false), []declarations.TypeSignatureParameter{declarations.VariableParameter("n")}, false)
	declaration := declarations.NewDeclarationSignature([]*declarations.TypeSignature{text, text}, text)
	bound := uint64(32)
	actual := semantics.NewVarCharType(&bound, true)
	for _, arguments := range [][]*semantics.Type{nil, {actual}, {semantics.Int64Type, semantics.Int64Type}, {actual, semantics.NewVarCharType(nil, false)}} {
		signature, check := ProbeDeclarationBinding(declaration, arguments)
		require.Equal(t, DeclarationArgumentsMismatch, check.Code())
		require.True(t, check.Unsupported())
		require.Nil(t, signature)
	}
	signature, check := ProbeDeclarationBinding(declaration, []*semantics.Type{actual, actual})
	require.True(t, check.Supported())
	require.NoError(t, check.Err())
	require.True(t, signature.ResultType().Equal(actual.WithNullability(false)))
}
