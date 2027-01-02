package declarations

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Verify invalid declaration semantics assert at construction in debug builds.
func TestFunctionDeclarationAssertions(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("requires debug assertions")
	}
	for _, mutate := range []func(*FunctionDeclaration){
		func(d *FunctionDeclaration) { d.Signature = nil },
		func(d *FunctionDeclaration) { d.NullPolicies = nil },
		func(d *FunctionDeclaration) { d.NullPolicies[0] = functionutils.PassNull },
		func(d *FunctionDeclaration) { d.BuiltInName = utils.Some(functionutils.BuiltInFunctionName("")) },
		func(d *FunctionDeclaration) { d.Operator = utils.Some(functionutils.OperatorType(0)) },
		func(d *FunctionDeclaration) { d.Operator = utils.Some(functionutils.Negate) },
	} {
		invalid := NewFunctionDeclaration(functionutils.NewFunctionName("test", "equal"), NewDeclarationSignature([]*TypeSignature{NewConcreteTypeSignature(semantics.Int64Type), NewConcreteTypeSignature(semantics.Int64Type)}, NewConcreteTypeSignature(semantics.BoolType)), "", utils.Some(functionutils.BuiltInInt64Equal), utils.Some(functionutils.Equal), []functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull})
		mutate(&invalid)
		require.Panics(t, func() {
			NewFunctionDeclaration(invalid.Name, invalid.Signature, invalid.DisplayName, invalid.BuiltInName, invalid.Operator, invalid.NullPolicies)
		})
	}
}
