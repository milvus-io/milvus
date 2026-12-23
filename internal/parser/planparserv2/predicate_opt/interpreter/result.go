// Package interpreter provides complete and partial evaluation of immutable optimizer expressions.
package interpreter

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Distinguishes missing execution/input from invalid runtime bindings and results.
type ErrorCategory uint8

const (
	// A required reference has no binding.
	UnavailableInput ErrorCategory = iota + 1
	// The expression or its execution is unsupported or disallowed.
	EvaluationUnavailable
	// A supplied binding has a different complete Type.
	InvalidBinding
	// A result has a different complete Type.
	InvalidResult
)

// Preserves an interpreter outcome and its typed diagnostic or underlying cause.
type Error struct {
	// Stable evaluation boundary classification.
	category ErrorCategory
	// Original typed cause.
	cause error
}

// Returns the interpreter outcome.
func (e *Error) Category() ErrorCategory { return e.category }

// Returns the diagnostic text.
func (e *Error) Error() string { return e.cause.Error() }

// Preserves the original cause.
func (e *Error) Unwrap() error { return e.cause }

// Creates a typed boundary error without losing a supplied cause.
func interpreterError(category ErrorCategory, message string, cause error) error {
	if cause == nil {
		if category == EvaluationUnavailable || category == UnavailableInput {
			cause = merr.Wrap(merr.ErrServiceUnimplemented, message)
		} else {
			cause = merr.WrapErrServiceInternalMsg(message)
		}
	} else {
		cause = merr.Wrap(cause, message)
	}
	return &Error{category: category, cause: cause}
}

// Contains exactly one known Value or residual Expression; the zero value is invalid.
type Result struct {
	// Shared immutable evaluated value, including typed NULL.
	known *semantics.Value
	// Shared immutable unevaluated expression.
	residual expressions.Expression
}

// Requires the known Value to retain the original expression's complete Type.
func NewKnownResult(expected *semantics.Type, value *semantics.Value) (Result, error) {
	assertions.True(expected != nil && value != nil, "expected a Type and Value")
	if !expected.Equal(value.Type()) {
		return Result{}, interpreterError(InvalidResult, "interpreter: known result Type mismatch", nil)
	}
	return Result{known: value}, nil
}

// Requires the residual expression to retain the original complete Type.
func NewResidualResult(expected *semantics.Type, expression expressions.Expression) (Result, error) {
	assertions.True(expected != nil && expression != nil, "expected a Type and expression")
	if !expected.Equal(expression.Type()) {
		return Result{}, interpreterError(InvalidResult, "interpreter: residual Type mismatch", nil)
	}
	return Result{residual: expression}, nil
}

// Reports whether exactly one result alternative is present.
func (r Result) IsValid() bool { return (r.known != nil) != (r.residual != nil) }

// Returns a known value, when present.
func (r Result) Known() (*semantics.Value, bool) { return r.known, r.known != nil }

// Returns a residual expression, when present.
func (r Result) Residual() (expressions.Expression, bool) { return r.residual, r.residual != nil }

// Returns the complete result Type; construction is required.
func (r Result) Type() *semantics.Type {
	assertions.True(r.IsValid(), "expected a constructed Result")
	if r.known != nil {
		return r.known.Type()
	}
	return r.residual.Type()
}
