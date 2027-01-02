package declarations

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Verify syntax construction owns slices and shares the base.
func TestParameterizedTypeSignature(t *testing.T) {
	base := semantics.NewVarCharType(nil, false)
	parameters := []TypeSignatureParameter{VariableParameter("n")}
	signature := NewParameterizedTypeSignature(base, parameters, true)
	parameters[0] = LiteralParameter(32)
	require.Equal(t, ParameterizedSignatureKind, signature.Kind())
	require.Same(t, base, signature.Base())
	require.True(t, signature.Nullability())
	view := signature.Parameters()
	require.Equal(t, "n", view[0].Variable())
	view[0] = UnboundedParameter()
	require.Equal(t, "n", signature.Parameters()[0].Variable())
	scalar := NewParameterizedTypeSignature(semantics.Int64Type, nil, false)
	require.Empty(t, scalar.Parameters())
	require.Same(t, semantics.Int64Type, scalar.Base())
	require.False(t, scalar.Nullability())
}

// Verify finite and unbounded arguments retain their representation without eager normalization.
func TestLiteralParameters(t *testing.T) {
	base := semantics.NewVarCharType(nil, false)
	for _, number := range []uint64{0, 32, ^uint64(0)} {
		parameter := LiteralParameter(number)
		signature := NewParameterizedTypeSignature(base, []TypeSignatureParameter{parameter}, false)
		require.Equal(t, ParameterizedSignatureKind, signature.Kind())
		require.Equal(t, LiteralParameterKind, signature.Parameters()[0].Kind())
		require.Equal(t, number, signature.Parameters()[0].Literal())
	}
	signature := NewParameterizedTypeSignature(base, []TypeSignatureParameter{UnboundedParameter()}, true)
	require.Equal(t, UnboundedParameterKind, signature.Parameters()[0].Kind())
	fixed := NewConcreteTypeSignature(semantics.BoolTypeNullable)
	require.Equal(t, ConcreteSignatureKind, fixed.Kind())
	require.Same(t, semantics.BoolTypeNullable, fixed.Type())
	require.True(t, fixed.Nullability())
}

// Verify nested and named parameters represent array<varchar(n)> and named struct fields.
func TestNestedTypeParameters(t *testing.T) {
	textBase := semantics.NewVarCharType(nil, false)
	text := NewParameterizedTypeSignature(textBase, []TypeSignatureParameter{VariableParameter("n")}, true)
	arrayBase := semantics.NewArrayType(textBase, false)
	array := NewParameterizedTypeSignature(arrayBase, []TypeSignatureParameter{TypeParameter(text)}, false)
	require.Equal(t, TypeParameterKind, array.Parameters()[0].Kind())
	require.Same(t, text, array.Parameters()[0].Type())
	structure := NewParameterizedTypeSignature(semantics.NewStructType(nil, false), []TypeSignatureParameter{NamedTypeParameter("items", array)}, true)
	field := structure.Parameters()[0]
	require.Equal(t, NamedTypeParameterKind, field.Kind())
	require.Equal(t, "items", field.Name())
	require.Same(t, array, field.Type())
	require.Equal(t, "n", field.Type().Parameters()[0].Type().Parameters()[0].Variable())
}

// Verify debug assertions enforce names and active-alternative access.
func TestTypeSignatureAssertions(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("requires debug assertions")
	}
	for _, invalid := range []func(){
		func() { NewConcreteTypeSignature(nil) },
		func() { NewParameterizedTypeSignature(nil, nil, false) },
		func() { TypeParameter(nil) },
		func() { NamedTypeParameter("field", nil) },
		func() { VariableParameter("") },
		func() { NamedTypeParameter("", NewConcreteTypeSignature(semantics.BoolType)) },
	} {
		require.Panics(t, invalid)
	}
	concrete := NewConcreteTypeSignature(semantics.BoolType)
	symbolic := NewParameterizedTypeSignature(semantics.NewVarCharType(nil, false), []TypeSignatureParameter{VariableParameter("n")}, false)
	for _, invalid := range []func(){
		func() { concrete.Base() }, func() { concrete.Parameters() }, func() { symbolic.Type() },
		func() { UnboundedParameter().Literal() }, func() { LiteralParameter(0).Variable() },
		func() { LiteralParameter(0).Type() }, func() { TypeParameter(concrete).Name() },
	} {
		require.Panics(t, invalid)
	}
}

// Verify unsupported parameter grammars fail at construction in debug builds.
func TestTypeSignatureParameterAssertions(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("requires debug assertions")
	}
	text := semantics.NewVarCharType(nil, false)
	fixed := NewConcreteTypeSignature(semantics.BoolType)
	invalid := []func(){
		func() { NewParameterizedTypeSignature(text, nil, false) },
		func() { NewParameterizedTypeSignature(text, []TypeSignatureParameter{TypeParameter(fixed)}, false) },
		func() {
			NewParameterizedTypeSignature(semantics.BoolType, []TypeSignatureParameter{LiteralParameter(1)}, false)
		},
		func() { NewParameterizedTypeSignature(semantics.NewArrayType(text, false), nil, false) },
		func() {
			NewParameterizedTypeSignature(semantics.NewArrayType(text, false), []TypeSignatureParameter{NamedTypeParameter("x", fixed)}, false)
		},
		func() {
			NewParameterizedTypeSignature(semantics.NewStructType(nil, false), []TypeSignatureParameter{TypeParameter(fixed)}, false)
		},
		func() {
			NewParameterizedTypeSignature(semantics.NewStructType(nil, false), []TypeSignatureParameter{NamedTypeParameter("x", fixed), NamedTypeParameter("x", fixed)}, false)
		},
	}
	for _, construct := range invalid {
		require.Panics(t, construct)
	}
}
