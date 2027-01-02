package function_admission

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
)

// Resolves a target comparison without execution, asserting unique lookup and scalar comparison admission.
func ResolveComparisonHandle(context *fc.FunctionContext, operator fu.OperatorType, left, right *semantics.Type) *fc.FunctionHandle {
	assertions.True(context != nil && left != nil && right != nil, "expected constructed comparison inputs")
	assertions.True(operator.IsComparisonOperator(), "expected a comparison operator")
	if assertions.Enabled {
		assertions.True(functions.IsScalarComparison(operator, left, right) || functions.IsUnionNumericComparison(operator, left, right), "expected a supported comparison domain")
	}
	handle, err := context.ComparisonFunction(operator, left, right)
	assertions.True(err == nil, "target context must resolve a unique comparison")
	if assertions.Enabled {
		metadata, err := context.Metadata(handle)
		assertions.True(err == nil, "resolved handle must belong to the target context")
		resolved, present := metadata.Operator().Get()
		assertions.True(present && resolved == operator, "catalog comparison identity must match")
		_, supported := functions.RecognizeScalarComparison(metadata, left, right)
		numeric := functions.IsUnionNumericComparison(operator, left, right) &&
			metadata.Signature().ResultType().Equal(semantics.BoolType) &&
			metadata.NullPolicyAt(0) == fu.PropagateNull && metadata.NullPolicyAt(1) == fu.PropagateNull
		assertions.True(supported || numeric, "expected an admitted comparison contract")
	}
	return handle
}

// Constructs a comparison under asserted target-context and operand compatibility contracts.
func ResolveComparison(context *fc.FunctionContext, operator fu.OperatorType, left, right expressions.Expression) *expressions.CallExpression {
	handle := ResolveComparisonHandle(context, operator, left.Type(), right.Type())
	call, err := expressions.NewCallExpression(context, handle, []expressions.Expression{left, right})
	assertions.True(err == nil, "admitted comparison operands must construct a call")
	return call
}
