package declarations

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Describes an immutable operator requirement in its owning declaration's variable scope.
type OperatorDependency struct {
	// Scalar operator to resolve after substitution.
	operator functionutils.OperatorType
	// Ordered argument signatures in privately owned storage.
	arguments []*TypeSignature
}

// Copies argument syntax and asserts the operator family and arity.
func NewOperatorDependency(operator functionutils.OperatorType, arguments []*TypeSignature) OperatorDependency {
	if assertions.Enabled {
		assertions.True(operator.IsArithmeticOperator() || operator.IsComparisonOperator(), "expected a scalar dependency operator")
		arity := 2
		if operator == functionutils.Negate {
			arity = 1
		}
		assertions.True(len(arguments) == arity, "dependency operator arity mismatch")
		for _, argument := range arguments {
			assertions.True(argument != nil, "expected a dependency argument signature")
		}
	}
	return OperatorDependency{operator: operator, arguments: append([]*TypeSignature(nil), arguments...)}
}

// Returns the required scalar operator.
func (d OperatorDependency) Operator() functionutils.OperatorType { return d.operator }

// Returns an independent slice of shared immutable signatures.
func (d OperatorDependency) Arguments() []*TypeSignature {
	return append([]*TypeSignature(nil), d.arguments...)
}

// Substitutes the owning declaration's bindings without publishing partial arguments.
func (d OperatorDependency) ResolveArguments(bindings *SignatureBindings) ([]*semantics.Type, error) {
	arguments := make([]*semantics.Type, len(d.arguments))
	for i, signature := range d.arguments {
		typ, err := bindings.Resolve(signature)
		if err != nil {
			return nil, merr.Wrapf(err, "predicate_opt: dependency argument %d", i)
		}
		arguments[i] = typ
	}
	return arguments, nil
}
