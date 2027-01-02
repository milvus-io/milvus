package interpreter

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Evaluates ordered immutable expressions without rewriting rules or whole-graph validation.
// Calls use their retained contexts; optional equality services enable scalar IN.
type ExpressionInterpreter struct {
	// Equality lookup and execution service for IN only.
	equalityContext *fc.FunctionContext
}

// Creates an interpreter for literals, references, calls and logical operators.
func NewExpressionInterpreter() *ExpressionInterpreter { return &ExpressionInterpreter{} }

// Enables scalar IN using a stable equality context.
func NewExpressionInterpreterWithFunctionContext(context *fc.FunctionContext) *ExpressionInterpreter {
	assertions.True(context != nil, "expected an equality context")
	return &ExpressionInterpreter{equalityContext: context}
}

// Returns a known typed Value, or an error if required input or execution is unavailable.
func (i *ExpressionInterpreter) Evaluate(expression expressions.Expression, environment Environment) (*semantics.Value, error) {
	result, err := i.evaluate(expression, environment, false)
	if err != nil {
		return nil, err
	}
	value, _ := result.Known()
	return value, nil
}

// Retains unavailable computations as residuals while propagating semantic and contract failures.
func (i *ExpressionInterpreter) PartialEvaluate(expression expressions.Expression, environment Environment) (Result, error) {
	return i.evaluate(expression, environment, true)
}

// Dispatches supported semantics without entering opaque or unsupported special forms.
func (i *ExpressionInterpreter) evaluate(expression expressions.Expression, environment Environment, partial bool) (Result, error) {
	assertions.True(i != nil && expression != nil && environment != nil, "expected interpreter, expression and environment")
	switch node := expression.(type) {
	case *expressions.LiteralExpression:
		return NewKnownResult(node.Type(), node.Value())
	case *expressions.ReferenceExpression:
		resolved, err := ResolveReference(environment, node)
		if err != nil {
			return Result{}, err
		}
		if value, present := resolved.Get(); present {
			return NewKnownResult(node.Type(), value)
		}
		if !partial {
			return Result{}, interpreterError(UnavailableInput, "interpreter: reference is unavailable", nil)
		}
		return NewResidualResult(node.Type(), node)
	case *expressions.CallExpression:
		return i.evaluateCall(node, environment, partial)
	case *expressions.LogicalExpression:
		return i.evaluateLogical(node, environment, partial)
	case *expressions.SpecialFormExpression:
		if node.Form() == expressions.In {
			return i.evaluateInPredicate(node, environment, partial)
		}
	}
	return unavailable(expression, partial, nil)
}

// Retains an unsupported region whole in partial mode, preserving a failure cause in complete mode.
func unavailable(node expressions.Expression, partial bool, cause error) (Result, error) {
	if partial {
		return NewResidualResult(node.Type(), node)
	}
	return Result{}, interpreterError(EvaluationUnavailable, "interpreter: evaluation unavailable", cause)
}

// Visits children in order, preserving unencodable known children for residual reconstruction.
func (i *ExpressionInterpreter) evaluateChildren(node expressions.Expression, environment Environment, partial bool) ([]*semantics.Value, []expressions.Expression, bool, error) {
	children := node.Children()
	values := make([]*semantics.Value, len(children))
	allKnown := true
	for index, child := range children {
		result, err := i.evaluate(child, environment, partial)
		if err != nil {
			return nil, nil, false, merr.Wrapf(err, "interpreter: child %d of %T", index, node)
		}
		if value, known := result.Known(); known {
			values[index] = value
			if partial {
				children[index] = materializeKnown(child, value)
			}
		} else {
			allKnown = false
			children[index], _ = result.Residual()
		}
	}
	return values, children, allKnown, nil
}

// Keeps an original expression when its known value has no native literal encoding.
func materializeKnown(original expressions.Expression, value *semantics.Value) expressions.Expression {
	if literal, ok := original.(*expressions.LiteralExpression); ok && literal.Value().Equal(value) {
		return original
	}
	if !expressions.LiteralEncodable(value) {
		return original
	}
	return expressions.NewLiteralExpression(value)
}

// Reuses an unchanged residual without forcing reconstruction or metadata lookup.
func residualWithChildren(node expressions.Expression, children []expressions.Expression) (Result, error) {
	changed := false
	for index, child := range children {
		changed = changed || child != node.ChildAt(index)
	}
	if !changed {
		return NewResidualResult(node.Type(), node)
	}
	rebuilt, err := node.WithChildren(children)
	if err != nil {
		return Result{}, err
	}
	return NewResidualResult(node.Type(), rebuilt)
}
