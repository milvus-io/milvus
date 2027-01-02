package declarations

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func dependencyDeclaration(arguments []*TypeSignature, dependencies ...OperatorDependency) FunctionDeclaration {
	policies := make([]fu.NullPolicy, len(arguments))
	for i := range policies {
		policies[i] = fu.PropagateNull
	}
	return NewFunctionDeclaration(fu.NewFunctionName("test", "dependent"),
		NewDeclarationSignature(arguments, NewConcreteTypeSignature(semantics.BoolType)), "",
		utils.Optional[fu.BuiltInFunctionName]{}, utils.Optional[fu.OperatorType]{}, policies, dependencies...)
}

func TestOperatorDependencyOwnershipAndResolution(t *testing.T) {
	variable := NewTypeVariableSignature("T", false)
	text := textSignature("T")
	arguments := []*TypeSignature{variable, text}
	dependency := NewOperatorDependency(fu.Equal, arguments)
	dependencies := []OperatorDependency{dependency}
	declaration := dependencyDeclaration(arguments, dependencies...)
	arguments[0] = text
	dependencies[0] = NewOperatorDependency(fu.NotEqual, arguments)
	dependency.Arguments()[0] = text
	require.Equal(t, fu.Equal, declaration.Dependencies()[0].Operator())
	require.Same(t, variable, declaration.Dependencies()[0].Arguments()[0])

	limit := uint64(16)
	actual := []*semantics.Type{semantics.Int64TypeNullable, semantics.NewVarCharType(&limit, true)}
	bindings, ok := declaration.Signature.BindArguments(actual)
	require.True(t, ok)
	resolved, err := dependency.ResolveArguments(bindings)
	require.NoError(t, err)
	require.True(t, resolved[0].Equal(semantics.Int64Type))
	require.True(t, resolved[1].Equal(actual[1].WithNullability(false)))
	empty, _ := BindTypeSignatures(nil, nil)
	resolved, err = dependency.ResolveArguments(empty)
	require.Nil(t, resolved)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "dependency argument 0")
}

func TestOperatorDependencyRenaming(t *testing.T) {
	typ := func(name string) *TypeSignature { return NewTypeVariableSignature(name, false) }
	tv, uv, xv, yv := typ("T"), typ("U"), typ("X"), typ("Y")
	left := dependencyDeclaration([]*TypeSignature{tv, uv}, NewOperatorDependency(fu.Equal, []*TypeSignature{tv, tv}))
	right := dependencyDeclaration([]*TypeSignature{xv, yv}, NewOperatorDependency(fu.Equal, []*TypeSignature{xv, xv}))
	require.True(t, left.EqualDependencies(right))
	require.True(t, right.EqualDependencies(left))
	for _, other := range []FunctionDeclaration{
		dependencyDeclaration([]*TypeSignature{xv, yv}),
		dependencyDeclaration([]*TypeSignature{xv, yv}, NewOperatorDependency(fu.Equal, []*TypeSignature{yv, yv})),
		dependencyDeclaration([]*TypeSignature{xv, yv}, NewOperatorDependency(fu.NotEqual, []*TypeSignature{xv, xv})),
		dependencyDeclaration([]*TypeSignature{xv, yv}, NewOperatorDependency(fu.Equal, []*TypeSignature{xv, NewTypeVariableSignature("X", true)})),
	} {
		require.True(t, left.Signature.Equal(other.Signature))
		require.False(t, left.EqualDependencies(other))
		require.False(t, other.EqualDependencies(left))
	}
}

func TestOperatorDependencyAssertions(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("requires debug assertions")
	}
	variable := NewTypeVariableSignature("T", false)
	for _, invalid := range []func(){
		func() { NewOperatorDependency(0, []*TypeSignature{variable, variable}) },
		func() { NewOperatorDependency(fu.Equal, []*TypeSignature{variable}) },
		func() { NewOperatorDependency(fu.Negate, []*TypeSignature{variable, variable}) },
		func() { NewOperatorDependency(fu.Negate, []*TypeSignature{nil}) },
		func() { dependencyDeclaration([]*TypeSignature{variable}, OperatorDependency{}) },
		func() {
			dependencyDeclaration(nil, NewOperatorDependency(fu.Equal, []*TypeSignature{variable, variable}))
		},
		func() {
			dependencyDeclaration([]*TypeSignature{textSignature("T")}, NewOperatorDependency(fu.Equal, []*TypeSignature{variable, variable}))
		},
	} {
		require.Panics(t, invalid)
	}
}
