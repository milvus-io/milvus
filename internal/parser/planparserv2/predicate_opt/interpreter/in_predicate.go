package interpreter

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
)

// Admits the original literal candidate list before evaluating the target; every equality runs even after a match.
func (i *ExpressionInterpreter) evaluateInPredicate(node *expressions.SpecialFormExpression, environment Environment, partial bool) (Result, error) {
	if node.ChildCount() < 2 || i.equalityContext == nil {
		return unavailable(node, partial, nil)
	}
	candidates := make([]*semantics.Value, node.ChildCount()-1)
	for index := 1; index < node.ChildCount(); index++ {
		literal, ok := node.ChildAt(index).(*expressions.LiteralExpression)
		if !ok || literal.Type().Nullable() {
			return unavailable(node, partial, nil)
		}
		candidates[index-1] = literal.Value()
	}
	target, err := i.evaluate(node.ChildAt(0), environment, partial)
	if err != nil {
		return Result{}, err
	}
	value, known := target.Known()
	if !known {
		children := node.Children()
		children[0], _ = target.Residual()
		return residualWithChildren(node, children)
	}
	matched, hasNull := false, false
	for _, candidate := range candidates {
		equal, err := EvaluateInPredicateEquality(i.equalityContext, value, candidate)
		if err != nil {
			if retainUnavailable(err, true) {
				return unavailable(node, partial, err)
			}
			return Result{}, err
		}
		if equal.IsNull() {
			hasNull = true
		} else {
			matched = matched || equal.Bool()
		}
	}
	if !matched && hasNull {
		return NewKnownResult(node.Type(), semantics.NewNull(node.Type()))
	}
	return NewKnownResult(node.Type(), semantics.NewBool(node.Type(), matched))
}

// Resolves SQL scalar equality through the supplied context without coercion or structural Value equality.
func EvaluateInPredicateEquality(context *fc.FunctionContext, left, right *semantics.Value) (*semantics.Value, error) {
	assertions.True(context != nil && left != nil && right != nil, "expected equality context and Values")
	for _, value := range []*semantics.Value{left, right} {
		switch value.Type().Kind() {
		case schemapb.DataType_Bool, schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Timestamptz, schemapb.DataType_Float, schemapb.DataType_Double, schemapb.DataType_VarChar:
		default:
			return nil, fc.NewEvaluationError(fc.EvaluationUnavailable, nil)
		}
	}
	handle, err := context.ComparisonFunction(fu.Equal, left.Type(), right.Type())
	if err != nil {
		return nil, err
	}
	metadata, err := context.Metadata(handle)
	if err != nil {
		return nil, err
	}
	signature, err := metadata.BindFunctionSignature([]*semantics.Type{left.Type(), right.Type()})
	if err != nil {
		return nil, err
	}
	boolean := semantics.BoolType.WithNullability(left.Type().Nullable() || right.Type().Nullable())
	if !signature.ResultType().Equal(boolean) {
		return nil, interpreterError(InvalidResult, "interpreter: equality result must be Boolean with propagated nullability", nil)
	}
	result, err := context.Evaluate(handle, []*semantics.Value{left, right})
	if err != nil {
		return nil, err
	}
	if !result.Type().Equal(boolean) {
		return nil, interpreterError(InvalidResult, "interpreter: equality returned incorrect Type", nil)
	}
	return result, nil
}
