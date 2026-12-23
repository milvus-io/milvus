package functions

import (
	"fmt"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Identifies a local binding outcome independently of Milvus wire error codes.
type BindingCode uint8

const (
	BindingSupported BindingCode = iota
	DeclarationArgumentsMismatch
	DeclarationArgumentResolution
	DeclarationResultResolution
	CallArityMismatch
	CallArgumentTypeMismatch
	CallNullPolicyUnspecified
)

// Retains compact failure details without formatting a diagnostic; the zero value means success.
type BindingCheck struct {
	// Local outcome; zero is success.
	code BindingCode
	// Argument position for failures concerning a specific parameter.
	argument int
	// Original resolution failure, retained without formatting.
	cause error
}

// Returns the precise binding outcome without inspecting or formatting a cause.
func (c BindingCheck) Code() BindingCode { return c.code }

// Reports successful binding.
func (c BindingCheck) Supported() bool { return c.code == BindingSupported }

// Distinguishes candidate refusal from declaration contract failures.
func (c BindingCheck) Unsupported() bool {
	switch c.code {
	case DeclarationArgumentsMismatch, CallArityMismatch, CallArgumentTypeMismatch, CallNullPolicyUnspecified:
		return true
	default:
		return false
	}
}

// Materializes the existing typed error only when needed; messages remain deferred until Error is called.
func (c BindingCheck) Err() error {
	switch c.code {
	case BindingSupported:
		return nil
	case DeclarationArgumentsMismatch, DeclarationArgumentResolution, DeclarationResultResolution:
		return &DeclarationBindingError{bindingFailure{c}}
	default:
		return &FunctionBindingError{bindingFailure{c}}
	}
}

// Shares immutable classification and lazy diagnostics between declaration and call failures.
type bindingFailure struct{ check BindingCheck }

// Returns the local failure code.
func (e bindingFailure) Code() BindingCode { return e.check.code }

// Reports ordinary binding refusal without constructing an error chain.
func (e bindingFailure) Unsupported() bool { return e.check.Unsupported() }

// Preserves the original resolution cause or the established unsupported sentinel.
func (e bindingFailure) Unwrap() error {
	if e.check.cause != nil {
		return e.check.cause
	}
	if e.check.Unsupported() {
		return merr.ErrServiceUnimplemented
	}
	return nil
}

// Formats the established diagnostic on demand without caching or mutating the error.
func (e bindingFailure) Error() string {
	var message string
	switch e.check.code {
	case DeclarationArgumentsMismatch:
		message = "predicate_opt: declaration argument domains or arity do not match"
	case DeclarationArgumentResolution:
		message = fmt.Sprintf("predicate_opt: declaration argument %d", e.check.argument)
	case DeclarationResultResolution:
		message = "predicate_opt: declaration result"
	case CallArityMismatch:
		message = "predicate_opt: call arity does not match"
	case CallArgumentTypeMismatch, CallNullPolicyUnspecified:
		message = fmt.Sprintf("predicate_opt: call argument %d is unsupported", e.check.argument)
	default:
		return "predicate_opt: unknown binding failure"
	}
	return fmt.Sprintf("%s: %v", message, e.Unwrap())
}

// Retains the declaration failure's code and cause for errors.As and errors.Is callers.
type DeclarationBindingError struct{ bindingFailure }

// Retains the call failure's code and cause for errors.As and errors.Is callers.
type FunctionBindingError struct{ bindingFailure }
