package declarations

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functiondeclarations "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Registers generic containment with element equality and nonnullable candidates/elements.
// Equality metadata establishes applicability; native export and evaluator availability remain separate.
func ArrayContainmentDeclarations() []functiondeclarations.FunctionDeclaration {
	element := functiondeclarations.NewTypeVariableSignature("T", false)
	array := functiondeclarations.NewParameterizedTypeSignature(
		semantics.NewArrayType(semantics.BoolType, false),
		[]functiondeclarations.TypeSignatureParameter{functiondeclarations.TypeParameter(element)}, false,
	)
	equality := functiondeclarations.NewOperatorDependency(functionutils.Equal, []*functiondeclarations.TypeSignature{element, element})
	families := []struct {
		name      functionutils.BuiltInFunctionName
		candidate *functiondeclarations.TypeSignature
	}{
		{functionutils.BuiltInArrayContains, element},
		{functionutils.BuiltInArrayContainsAny, array},
		{functionutils.BuiltInArrayContainsAll, array},
	}
	result := make([]functiondeclarations.FunctionDeclaration, 0, len(families))
	for _, family := range families {
		result = append(result, functiondeclarations.NewFunctionDeclaration(
			functionutils.NewFunctionName("milvus", string(family.name)),
			functiondeclarations.NewDeclarationSignature([]*functiondeclarations.TypeSignature{array, family.candidate}, functiondeclarations.NewConcreteTypeSignature(semantics.BoolType)),
			string(family.name), utils.Some(family.name), utils.Optional[functionutils.OperatorType]{},
			[]functionutils.NullPolicy{functionutils.PropagateNull, functionutils.NullPolicyUnspecified}, equality,
		))
	}
	return result
}
