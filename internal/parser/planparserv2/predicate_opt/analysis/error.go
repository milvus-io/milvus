package analysis

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Distinguishes invalid associations, incompatible universes and unavailable exact analysis.
type ErrorCategory uint8

const (
	InvalidInput ErrorCategory = iota + 1
	IncompatibleTypes
	Unsupported
)

// Retains an analysis-local category and its typed diagnostic cause.
type Error struct {
	// Classification independent of the underlying Milvus code.
	category ErrorCategory
	// Original diagnostic preserved for error inspection.
	cause error
}

// Creates a typed analysis failure, preserving a supplied cause.
func NewError(category ErrorCategory, message string, cause error) *Error {
	assertions.True(category >= InvalidInput && category <= Unsupported, "expected an analysis error category")
	if cause == nil {
		if category == Unsupported {
			cause = merr.Wrap(merr.ErrServiceUnimplemented, message)
		} else {
			cause = merr.WrapErrServiceInternalMsg("%s", message)
		}
	} else {
		cause = merr.Wrap(cause, message)
	}
	return &Error{category: category, cause: cause}
}

// Returns the analysis-local failure category.
func (e *Error) Category() ErrorCategory { return e.category }

// Returns the underlying diagnostic text.
func (e *Error) Error() string { return e.cause.Error() }

// Preserves the cause for error inspection.
func (e *Error) Unwrap() error { return e.cause }
