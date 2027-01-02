package interpreter

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
)

// Evaluates every argument before invoking the retained context, even after a known NULL.
func (i *ExpressionInterpreter) evaluateCall(call *expressions.CallExpression, environment Environment, partial bool) (Result, error) {
	values, children, allKnown, err := i.evaluateChildren(call, environment, partial)
	if err != nil {
		return Result{}, err
	}
	if allKnown {
		value, err := call.Context().Evaluate(call.Handle(), values)
		if err == nil {
			return NewKnownResult(call.Type(), value)
		}
		if !retainUnavailable(err, false) {
			return Result{}, err
		}
		if !partial {
			return unavailable(call, false, err)
		}
	}
	return residualWithChildren(call, children)
}

// Examines all wrapped/joined categories so semantic and contract failures override availability.
func retainUnavailable(err error, allowLookupMiss bool) bool {
	available, blocked := false, false
	var visit func(error)
	visit = func(cause error) {
		switch failure := cause.(type) {
		case *fc.EvaluationError:
			if failure.Category() == fc.EvaluationUnavailable || failure.Category() == fc.EvaluationDisallowed {
				available = true
			} else {
				blocked = true
			}
		case *fc.CatalogError:
			if allowLookupMiss && failure.Category() == fc.UnsupportedLookup {
				available = true
			} else {
				blocked = true
			}
		case *functions.FunctionBindingError, *functions.DeclarationBindingError:
			blocked = true
		case *Error:
			blocked = true
		}
		switch wrapped := cause.(type) {
		case interface{ Unwrap() []error }:
			for _, child := range wrapped.Unwrap() {
				visit(child)
			}
		case interface{ Unwrap() error }:
			visit(wrapped.Unwrap())
		}
	}
	visit(err)
	return available && !blocked
}
