package declarations

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Builds symbolic text signatures without performing declaration binding.
func textSignature(name string) *TypeSignature {
	return NewParameterizedTypeSignature(semantics.NewVarCharType(nil, false), []TypeSignatureParameter{VariableParameter(name)}, false)
}

// Verify owned slices, shared descriptors and zero-argument declarations.
func TestDeclarationSignatureOwnership(t *testing.T) {
	n := textSignature("n")
	arguments := []*TypeSignature{n}
	declaration := NewDeclarationSignature(arguments, n)
	fixed := NewConcreteTypeSignature(semantics.BoolType)
	arguments[0] = fixed
	view := declaration.Arguments()
	view[0] = fixed
	require.Equal(t, 1, declaration.ArgumentCount())
	require.Same(t, n, declaration.ArgumentAt(0))
	require.Same(t, n, declaration.Result())
	for _, args := range [][]*TypeSignature{nil, {}} {
		zero := NewDeclarationSignature(args, fixed)
		require.Zero(t, zero.ArgumentCount())
		require.Empty(t, zero.Arguments())
		require.Same(t, fixed, zero.Result())
	}
}

// Verify bijective renaming includes shared subtrees and result-variable relationships.
func TestDeclarationSignatureRenaming(t *testing.T) {
	n, m, x := textSignature("n"), textSignature("m"), textSignature("x")
	fixed := NewConcreteTypeSignature(semantics.BoolType)
	repeated := NewDeclarationSignature([]*TypeSignature{n, n}, n)
	renamed := NewDeclarationSignature([]*TypeSignature{m, m}, m)
	require.True(t, repeated.Equal(renamed))
	require.True(t, renamed.Equal(repeated))
	independent := NewDeclarationSignature([]*TypeSignature{m, x}, m)
	require.False(t, repeated.Equal(independent))
	require.False(t, independent.Equal(repeated))
	require.False(t, independent.Equal(NewDeclarationSignature([]*TypeSignature{m, x}, x)))
	// The first shared pointer must still establish its variable mapping.
	require.False(t, NewDeclarationSignature([]*TypeSignature{n, m}, fixed).Equal(NewDeclarationSignature([]*TypeSignature{n, n}, fixed)))
	require.False(t, repeated.Equal(NewDeclarationSignature([]*TypeSignature{n}, n)))
}

// Verify nested renaming preserves field names, literal parameters and declared nullability.
func TestDeclarationSignatureNestedEquality(t *testing.T) {
	nested := func(name, field string) *TypeSignature {
		text := textSignature(name)
		array := NewParameterizedTypeSignature(semantics.NewArrayType(semantics.BoolType, false), []TypeSignatureParameter{TypeParameter(text)}, false)
		return NewParameterizedTypeSignature(semantics.NewStructType(nil, false), []TypeSignatureParameter{NamedTypeParameter(field, array)}, false)
	}
	left, right := nested("n", "items"), nested("m", "items")
	declaration := NewDeclarationSignature([]*TypeSignature{left}, textSignature("n"))
	require.True(t, declaration.Equal(NewDeclarationSignature([]*TypeSignature{right}, textSignature("m"))))
	require.False(t, declaration.Equal(NewDeclarationSignature([]*TypeSignature{nested("m", "other")}, textSignature("m"))))
	base := semantics.NewVarCharType(nil, false)
	literal := func(p TypeSignatureParameter, nullable bool) *DeclarationSignature {
		return NewDeclarationSignature(nil, NewParameterizedTypeSignature(base, []TypeSignatureParameter{p}, nullable))
	}
	require.False(t, literal(LiteralParameter(0), false).Equal(literal(UnboundedParameter(), false)))
	require.False(t, literal(LiteralParameter(1), false).Equal(literal(LiteralParameter(2), false)))
	require.False(t, literal(LiteralParameter(1), false).Equal(literal(LiteralParameter(1), true)))
	require.False(t, NewDeclarationSignature(nil, NewConcreteTypeSignature(semantics.Int8Type)).Equal(NewDeclarationSignature(nil, NewConcreteTypeSignature(semantics.Int64Type))))
}

// Verify construction catches result-only variables even inside named nested types.
func TestDeclarationSignatureAssertions(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("requires debug assertions")
	}
	fixed := NewConcreteTypeSignature(semantics.BoolType)
	result := NewParameterizedTypeSignature(semantics.NewStructType(nil, false), []TypeSignatureParameter{NamedTypeParameter("value", textSignature("missing"))}, false)
	for _, invalid := range []func(){
		func() { NewDeclarationSignature(nil, nil) },
		func() { NewDeclarationSignature([]*TypeSignature{nil}, fixed) },
		func() { NewDeclarationSignature([]*TypeSignature{fixed}, result) },
	} {
		require.Panics(t, invalid)
	}
}

func TestWholeTypeVariableRenaming(t *testing.T) {
	variable := func(name string) *TypeSignature { return NewTypeVariableSignature(name, false) }
	left := NewDeclarationSignature([]*TypeSignature{arraySignature(variable("T")), variable("T"), textSignature("T")}, variable("T"))
	right := NewDeclarationSignature([]*TypeSignature{arraySignature(variable("U")), variable("U"), textSignature("N")}, variable("U"))
	require.True(t, left.Equal(right))
	require.True(t, right.Equal(left))
	for _, different := range []*DeclarationSignature{
		NewDeclarationSignature([]*TypeSignature{arraySignature(variable("U")), variable("V"), textSignature("N")}, variable("U")),
		NewDeclarationSignature([]*TypeSignature{arraySignature(NewTypeVariableSignature("U", true)), variable("U"), textSignature("N")}, variable("U")),
		NewDeclarationSignature(right.Arguments(), NewTypeVariableSignature("U", true)),
		NewDeclarationSignature(right.Arguments(), textSignature("N")),
	} {
		require.False(t, left.Equal(different))
		require.False(t, different.Equal(left))
	}
	independent := NewDeclarationSignature([]*TypeSignature{variable("T"), variable("U")}, variable("T"))
	repeated := NewDeclarationSignature([]*TypeSignature{variable("V"), variable("V")}, variable("V"))
	require.False(t, independent.Equal(repeated))
	require.False(t, repeated.Equal(independent))
}

func TestWholeTypeVariableAssertions(t *testing.T) {
	variable := NewTypeVariableSignature("T", true)
	require.Equal(t, TypeVariableSignatureKind, variable.Kind())
	require.Equal(t, "T", variable.Variable())
	require.True(t, variable.Nullability())
	if !assertions.Enabled {
		t.Skip("requires debug assertions")
	}
	for _, invalid := range []func(){
		func() { NewTypeVariableSignature("", false) },
		func() { variable.Type() },
		func() { variable.Base() },
		func() { variable.Parameters() },
		func() { textSignature("T").Variable() },
		func() { NewConcreteTypeSignature(semantics.BoolType).Variable() },
		func() { NewDeclarationSignature(nil, arraySignature(variable)) },
		func() { NewDeclarationSignature([]*TypeSignature{textSignature("T")}, variable) },
		func() { NewDeclarationSignature([]*TypeSignature{variable}, textSignature("T")) },
	} {
		require.Panics(t, invalid)
	}
}
