package context

import (
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Executes synchronously on implementation-typed Values without retaining or mutating the argument slice.
type FunctionImplementation func(arguments []*semantics.Value) (*semantics.Value, error)

// Associates execution with a declared overload across all its admitted instantiations.
type ImplementationRegistration struct {
	// Exact qualified declaration identity.
	Name functionutils.FunctionName
	// Immutable declared signature, compared modulo variable renaming.
	Signature *declarations.DeclarationSignature
	// Non-nil callback; captured state must support the intended concurrency.
	Implementation FunctionImplementation
}

// Shares immutable catalog identities and owns frozen evaluator associations.
// Concurrent evaluation requires thread-safe callbacks; the zero value is invalid.
type FunctionContext struct {
	// Shared declaration and handle identity domain.
	catalog *FunctionCatalog
	// Optional callbacks indexed by canonical declaration position.
	implementations []FunctionImplementation
}

// Copies evaluator associations and asserts valid, unique declaration registrations.
func NewFunctionContext(catalog *FunctionCatalog, registrations []ImplementationRegistration) *FunctionContext {
	assertions.True(catalog != nil, "expected a constructed catalog")
	c := &FunctionContext{catalog: catalog, implementations: make([]FunctionImplementation, len(catalog.entries))}
	for _, registration := range registrations {
		assertions.True(registration.Signature != nil && registration.Implementation != nil, "expected a declaration signature and implementation")
		identity, found := catalog.DeclarationID(registration.Name, registration.Signature)
		assertions.True(found, "implementation declaration is not registered in catalog")
		assertions.True(c.implementations[identity.index] == nil, "duplicate implementation registration")
		c.implementations[identity.index] = registration.Implementation
	}
	return c
}

// Resolves a qualified name independently of evaluator availability.
func (c *FunctionContext) LookupFunction(name functionutils.FunctionName, arguments []*semantics.Type) (*FunctionHandle, error) {
	return c.catalog.LookupFunction(name, arguments)
}

// Resolves a built-in independently of execution availability.
func (c *FunctionContext) LookupBuiltInFunction(name functionutils.BuiltInFunctionName, arguments []*semantics.Type) (*FunctionHandle, error) {
	return c.catalog.LookupBuiltInFunction(name, arguments)
}

// Resolves arithmetic through the catalog's family and arity checks.
func (c *FunctionContext) ArithmeticFunction(operator functionutils.OperatorType, arguments []*semantics.Type) (*FunctionHandle, error) {
	return c.catalog.ArithmeticFunction(operator, arguments)
}

// Resolves a binary comparison through the shared catalog.
func (c *FunctionContext) ComparisonFunction(operator functionutils.OperatorType, left, right *semantics.Type) (*FunctionHandle, error) {
	return c.catalog.ComparisonFunction(operator, []*semantics.Type{left, right})
}

// Reports arithmetic classification with assertion-checked handle ownership.
func (c *FunctionContext) IsArithmeticFunction(handle *FunctionHandle) bool {
	return c.catalog.IsArithmeticFunction(handle)
}

// Reports comparison classification with assertion-checked handle ownership.
func (c *FunctionContext) IsComparisonFunction(handle *FunctionHandle) bool {
	return c.catalog.IsComparisonFunction(handle)
}

// Returns resolved metadata while preserving catalog ownership errors.
func (c *FunctionContext) Metadata(handle *FunctionHandle) (*functions.FunctionMetadata, error) {
	return c.catalog.Metadata(handle)
}

// Distinguishes evaluation outcomes independently of underlying error codes.
type EvaluationErrorCategory uint8

const (
	EvaluationUnavailable EvaluationErrorCategory = iota + 1
	EvaluationDisallowed
	EvaluationFailure
	EvaluationContractViolation
)

// Carries an evaluation outcome while retaining the underlying failure.
type EvaluationError struct {
	// Semantic outcome for caller branching.
	category EvaluationErrorCategory
	// Typed diagnostic or callback cause.
	cause error
}

// Creates a categorized outcome, preserving a supplied cause or providing a typed default.
func NewEvaluationError(category EvaluationErrorCategory, cause error) *EvaluationError {
	assertions.True(category >= EvaluationUnavailable && category <= EvaluationContractViolation, "expected an evaluation error category")
	if cause == nil {
		if category == EvaluationUnavailable || category == EvaluationDisallowed {
			cause = merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: evaluation unavailable or disallowed")
		} else {
			cause = merr.WrapErrServiceInternalMsg("predicate_opt: evaluation failed or violated its contract")
		}
	}
	return &EvaluationError{category: category, cause: cause}
}

// Returns the semantic evaluation outcome.
func (e *EvaluationError) Category() EvaluationErrorCategory { return e.category }

// Returns the underlying diagnostic.
func (e *EvaluationError) Error() string { return e.cause.Error() }

// Preserves the cause for error inspection.
func (e *EvaluationError) Unwrap() error { return e.cause }

// Derives effective Types from Values, applies NULL policies and checks the callback's resolved result Type.
func (c *FunctionContext) Evaluate(handle *FunctionHandle, arguments []*semantics.Value) (*semantics.Value, error) {
	metadata, err := c.catalog.Metadata(handle)
	if err != nil {
		return nil, err
	}
	types := make([]*semantics.Type, len(arguments))
	for i, argument := range arguments {
		assertions.True(argument != nil, "expected a constructed Value")
		types[i] = argument.Type()
	}
	effective, err := metadata.BindFunctionSignature(types)
	if err != nil {
		return nil, NewEvaluationError(EvaluationContractViolation, merr.Wrap(err, "predicate_opt: invalid evaluation arguments"))
	}
	for i, argument := range arguments {
		if argument.IsNull() && metadata.NullPolicyAt(i) == functionutils.PropagateNull {
			return semantics.NewNull(effective.ResultType()), nil
		}
	}
	implementation := c.implementations[handle.index]
	if implementation == nil {
		return nil, NewEvaluationError(EvaluationUnavailable, nil)
	}
	resolved := metadata.Signature()
	adapted := make([]*semantics.Value, len(arguments))
	for i, argument := range arguments {
		adapted[i] = argument.WithNullability(resolved.ArgumentTypeAt(i).Nullable())
	}
	result, err := implementation(adapted)
	if err != nil {
		var evaluation *EvaluationError
		if errors.As(err, &evaluation) {
			return nil, err
		}
		return nil, NewEvaluationError(EvaluationFailure, merr.Wrap(err, "predicate_opt: function implementation failed"))
	}
	if result == nil || !result.Type().Equal(resolved.ResultType()) {
		return nil, NewEvaluationError(EvaluationContractViolation, merr.WrapErrServiceInternalMsg("predicate_opt: invalid implementation result"))
	}
	return result.WithNullability(effective.ResultType().Nullable()), nil
}
