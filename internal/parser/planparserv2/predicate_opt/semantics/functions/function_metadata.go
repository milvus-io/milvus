package functions

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Describes immutable implementation semantics independently of execution and call-site binding.
// Instances require construction; the zero value is invalid.
type FunctionMetadata struct {
	// Shared complete implementation signature.
	signature *FunctionSignature
	// Diagnostic label, excluded from function identity.
	displayName string
	// Optional standard built-in classification.
	builtInName utils.Optional[functionutils.BuiltInFunctionName]
	// Optional arithmetic or comparison classification.
	operator utils.Optional[functionutils.OperatorType]
	// Privately owned NULL policies in implementation-parameter order.
	nullPolicies []functionutils.NullPolicy
}

// Shares the signature and copies policies; debug assertions check classification and NULL-policy consistency.
// Inputs must use constructed signatures and defined policy constants.
func NewFunctionMetadata(
	signature *FunctionSignature,
	displayName string,
	builtInName utils.Optional[functionutils.BuiltInFunctionName],
	operator utils.Optional[functionutils.OperatorType],
	nullPolicies []functionutils.NullPolicy,
) *FunctionMetadata {
	if assertions.Enabled {
		assertions.True(signature != nil, "expected a FunctionSignature")
		name, hasName := builtInName.Get()
		assertions.True(!hasName || name != "", "expected a nonempty built-in function name")
		op, hasOperator := operator.Get()
		assertions.True(!hasOperator || op.IsArithmeticOperator() || op.IsComparisonOperator(), "expected an arithmetic or comparison operator")
		assertions.True(len(nullPolicies) == signature.ArgumentCount(), "null policy count must match signature arity")
		for i, policy := range nullPolicies {
			assertions.True(policy != functionutils.PassNull || signature.ArgumentTypeAt(i).Nullable(), "PassNull requires a nullable parameter")
		}
	}
	return &FunctionMetadata{
		signature: signature, displayName: displayName,
		builtInName: builtInName, operator: operator,
		nullPolicies: append([]functionutils.NullPolicy(nil), nullPolicies...),
	}
}

// Returns the shared immutable implementation signature.
func (m *FunctionMetadata) Signature() *FunctionSignature { return m.signature }

// Returns diagnostic text, which may be empty.
func (m *FunctionMetadata) DisplayName() string { return m.displayName }

// Returns the established built-in classification, if any.
func (m *FunctionMetadata) BuiltInName() utils.Optional[functionutils.BuiltInFunctionName] {
	return m.builtInName
}

// Returns the established scalar operator classification, if any.
func (m *FunctionMetadata) Operator() utils.Optional[functionutils.OperatorType] { return m.operator }

// Returns an independent policy slice in parameter order.
func (m *FunctionMetadata) NullPolicies() []functionutils.NullPolicy {
	return append([]functionutils.NullPolicy(nil), m.nullPolicies...)
}

// Reads one policy without allocating; the index must be in range.
func (m *FunctionMetadata) NullPolicyAt(index int) functionutils.NullPolicy {
	return m.nullPolicies[index]
}

// Derives effective call Types using exact domains and per-argument NULL policies.
func (m *FunctionMetadata) BindFunctionSignature(arguments []*semantics.Type) (*FunctionSignature, error) {
	result, check := m.probeResultType(arguments)
	if !check.Supported() {
		return nil, check.Err()
	}
	return NewFunctionSignature(arguments, result), nil
}

// Checks candidate bindability without constructing an effective signature or diagnostic error.
func (m *FunctionMetadata) ProbeFunctionBinding(arguments []*semantics.Type) BindingCheck {
	_, check := m.probeResultType(arguments)
	return check
}

// Shares call-domain checks and result nullability adaptation with checked signature binding.
func (m *FunctionMetadata) probeResultType(arguments []*semantics.Type) (*semantics.Type, BindingCheck) {
	implementation := m.Signature()
	if len(arguments) != implementation.ArgumentCount() {
		return nil, BindingCheck{code: CallArityMismatch}
	}
	result := implementation.ResultType()
	for i, actual := range arguments {
		assertions.True(actual != nil, "expected an actual Type")
		parameter := implementation.ArgumentTypeAt(i)
		policy := m.NullPolicyAt(i)
		if !parameter.EqualIgnoringOuterNullability(actual) {
			return nil, BindingCheck{code: CallArgumentTypeMismatch, argument: i}
		}
		if actual.Nullable() && policy == functionutils.NullPolicyUnspecified {
			return nil, BindingCheck{code: CallNullPolicyUnspecified, argument: i}
		}
		if actual.Nullable() && policy == functionutils.PropagateNull {
			result = result.WithNullability(true)
		}
	}
	return result, BindingCheck{}
}

// Wraps constructed implementation metadata as a fixed declaration with independently owned policies.
func DeclarationFromMetadata(name functionutils.FunctionName, metadata *FunctionMetadata) declarations.FunctionDeclaration {
	return declarations.NewFunctionDeclaration(name, DeclarationFromSignature(metadata.Signature()), metadata.DisplayName(), metadata.BuiltInName(), metadata.Operator(), metadata.NullPolicies())
}
