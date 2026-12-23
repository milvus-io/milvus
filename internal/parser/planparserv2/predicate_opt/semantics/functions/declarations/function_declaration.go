package declarations

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Supplies declaration syntax and implementation semantics for catalog registration.
// Construct with NewFunctionDeclaration; the zero value is invalid.
type FunctionDeclaration struct {
	// Qualified declaration identity.
	Name functionutils.FunctionName
	// Immutable argument/result syntax in one variable scope.
	Signature *DeclarationSignature
	// Diagnostic label, excluded from identity.
	DisplayName string
	// Optional built-in semantic classification.
	BuiltInName utils.Optional[functionutils.BuiltInFunctionName]
	// Optional scalar operator classification.
	Operator utils.Optional[functionutils.OperatorType]
	// NULL handling in implementation-parameter order.
	NullPolicies []functionutils.NullPolicy
	// Ordered immutable operator requirements, owned by this declaration.
	dependencies []OperatorDependency
}

// Copies policies and dependencies, asserting contracts without instantiating variables.
func NewFunctionDeclaration(
	name functionutils.FunctionName,
	signature *DeclarationSignature,
	displayName string,
	builtInName utils.Optional[functionutils.BuiltInFunctionName],
	operator utils.Optional[functionutils.OperatorType],
	nullPolicies []functionutils.NullPolicy,
	dependencies ...OperatorDependency,
) FunctionDeclaration {
	d := FunctionDeclaration{
		Name: name, Signature: signature, DisplayName: displayName,
		BuiltInName: builtInName, Operator: operator,
		NullPolicies: append([]functionutils.NullPolicy(nil), nullPolicies...),
		dependencies: append([]OperatorDependency(nil), dependencies...),
	}
	if assertions.Enabled {
		assertions.True(d.Signature != nil, "expected a declaration signature")
		assertions.True(len(d.NullPolicies) == d.Signature.ArgumentCount(), "policy count must match declaration arity")
		for i, argument := range d.Signature.Arguments() {
			assertions.True(d.NullPolicies[i] != functionutils.PassNull || argument.Nullability(), "PassNull requires a nullable parameter")
		}
		variables := make(map[signatureVariable]bool)
		for _, argument := range d.Signature.Arguments() {
			argument.visitVariables(func(variable signatureVariable) { variables[variable] = true })
		}
		for _, dependency := range d.dependencies {
			assertions.True(dependency.operator.IsArithmeticOperator() || dependency.operator.IsComparisonOperator(), "expected a constructed operator dependency")
			for _, argument := range dependency.arguments {
				argument.visitVariables(func(variable signatureVariable) {
					assertions.True(variables[variable], "dependency variable must occur in declaration arguments")
				})
			}
		}
		name, hasName := d.BuiltInName.Get()
		assertions.True(!hasName || name != "", "expected a nonempty built-in identity")
		if op, ok := d.Operator.Get(); ok {
			assertions.True(op.IsArithmeticOperator() || op.IsComparisonOperator(), "expected a scalar operator")
			arity := 2
			if op == functionutils.Negate {
				arity = 1
			}
			assertions.True(d.Signature.ArgumentCount() == arity, "operator arity mismatch")
		}
	}
	return d
}

// Shares the dependency slice in declaration order; callers must not modify it.
func (d FunctionDeclaration) Dependencies() []OperatorDependency {
	return d.dependencies
}

// Compares requirements under the same variable renaming as the owning signatures.
func (d FunctionDeclaration) EqualDependencies(other FunctionDeclaration) bool {
	if len(d.dependencies) != len(other.dependencies) {
		return false
	}
	forward := make(map[signatureVariable]signatureVariable)
	if !d.Signature.equal(other.Signature, forward) {
		return false
	}
	for i, left := range d.dependencies {
		right := other.dependencies[i]
		if left.operator != right.operator || len(left.arguments) != len(right.arguments) {
			return false
		}
		for j, argument := range left.arguments {
			if !equalSignature(argument, right.arguments[j], forward) {
				return false
			}
		}
	}
	return true
}
