package context

import (
	"slices"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Owns canonical declarations and immutable lookup routes; construct before use.
type FunctionCatalog struct {
	// Registration-ordered entries with independently owned policies.
	entries []declarations.FunctionDeclaration
	// Prebuilt immutable handles for concrete signatures; nil entries require binding.
	fixed []*FunctionHandle
	// Qualified-name candidate IDs.
	byName map[functionutils.FunctionName][]int
	// Built-in identity candidate IDs.
	byBuiltIn map[functionutils.BuiltInFunctionName][]int
	// Scalar operator candidate IDs.
	byOperator map[functionutils.OperatorType][]int
}

// Identifies one canonical declaration across its resolved instantiations; the zero value is invalid.
type DeclarationID struct {
	// Owning immutable catalog snapshot.
	catalog *FunctionCatalog
	// Canonical entry position, never exposed or serialized.
	index int
}

// Identifies catalog outcomes independently of underlying Milvus error codes.
type CatalogErrorCategory uint8

const (
	UnsupportedLookup CatalogErrorCategory = iota + 1
	AmbiguousLookup
	ContractViolation
	IncompatibleHandle
	UnknownHandle
)

// Carries a catalog outcome and preserves its underlying cause.
type CatalogError struct {
	// Semantic outcome used for branching.
	category CatalogErrorCategory
	// Contextual typed diagnostic.
	cause error
}

// Returns the semantic outcome.
func (e *CatalogError) Category() CatalogErrorCategory { return e.category }

// Reports ordinary lookup refusal, including ambiguity.
func (e *CatalogError) Unsupported() bool {
	return e.category == UnsupportedLookup || e.category == AmbiguousLookup
}

// Returns the contextual diagnostic.
func (e *CatalogError) Error() string { return e.cause.Error() }

// Preserves the cause and its original error code.
func (e *CatalogError) Unwrap() error { return e.cause }

// Copies registrations, canonicalizes equivalent declarations and builds immutable routes.
func NewFunctionCatalog(definitions []declarations.FunctionDeclaration) *FunctionCatalog {
	c := &FunctionCatalog{
		byName:     make(map[functionutils.FunctionName][]int),
		byBuiltIn:  make(map[functionutils.BuiltInFunctionName][]int),
		byOperator: make(map[functionutils.OperatorType][]int),
	}
	for _, definition := range definitions {
		duplicate := false
		for _, index := range c.byName[definition.Name] {
			previous := c.entries[index]
			if previous.Signature.Equal(definition.Signature) {
				if assertions.Enabled {
					assertions.True(previous.BuiltInName == definition.BuiltInName && previous.Operator == definition.Operator && slices.Equal(previous.NullPolicies, definition.NullPolicies) && previous.EqualDependencies(definition), "conflicting duplicate function declaration")
				}
				duplicate = true
				break
			}
		}
		if duplicate {
			continue
		}
		definition.NullPolicies = append([]functionutils.NullPolicy(nil), definition.NullPolicies...)
		index := len(c.entries)
		c.entries = append(c.entries, definition)
		c.byName[definition.Name] = append(c.byName[definition.Name], index)
		if name, ok := definition.BuiltInName.Get(); ok {
			c.byBuiltIn[name] = append(c.byBuiltIn[name], index)
		}
		if operator, ok := definition.Operator.Get(); ok {
			c.byOperator[operator] = append(c.byOperator[operator], index)
		}
	}
	c.fixed = make([]*FunctionHandle, len(c.entries))
	for index, d := range c.entries {
		if len(d.Dependencies()) != 0 || d.Signature.Result().Kind() != declarations.ConcreteSignatureKind {
			continue
		}
		concrete := true
		for i := 0; i < d.Signature.ArgumentCount(); i++ {
			if d.Signature.ArgumentAt(i).Kind() != declarations.ConcreteSignatureKind {
				concrete = false
				break
			}
		}
		if !concrete {
			continue
		}
		arguments := make([]*semantics.Type, d.Signature.ArgumentCount())
		for i := range arguments {
			arguments[i] = d.Signature.ArgumentAt(i).Type()
		}
		signature := functions.NewFunctionSignature(arguments, d.Signature.Result().Type())
		metadata := functions.NewFunctionMetadata(signature, d.DisplayName, d.BuiltInName, d.Operator, d.NullPolicies)
		c.fixed[index] = &FunctionHandle{catalog: c, index: index, metadata: metadata}
	}
	return c
}

// Resolves an exact qualified name using the shared candidate binder.
func (c *FunctionCatalog) LookupFunction(name functionutils.FunctionName, arguments []*semantics.Type) (*FunctionHandle, error) {
	return c.lookup(c.byName[name], arguments)
}

// Resolves a built-in semantic identity independently of diagnostic names.
func (c *FunctionCatalog) LookupBuiltInFunction(name functionutils.BuiltInFunctionName, arguments []*semantics.Type) (*FunctionHandle, error) {
	return c.lookup(c.byBuiltIn[name], arguments)
}

// Resolves a scalar arithmetic operator with its required arity.
func (c *FunctionCatalog) ArithmeticFunction(operator functionutils.OperatorType, arguments []*semantics.Type) (*FunctionHandle, error) {
	arity := 2
	if operator == functionutils.Negate {
		arity = 1
	}
	if !operator.IsArithmeticOperator() || len(arguments) != arity {
		return nil, &CatalogError{category: UnsupportedLookup, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: arithmetic family or arity mismatch")}
	}
	return c.lookup(c.byOperator[operator], arguments)
}

// Resolves a scalar comparison over two argument Types.
func (c *FunctionCatalog) ComparisonFunction(operator functionutils.OperatorType, arguments []*semantics.Type) (*FunctionHandle, error) {
	if !operator.IsComparisonOperator() || len(arguments) != 2 {
		return nil, &CatalogError{category: UnsupportedLookup, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: comparison family or arity mismatch")}
	}
	return c.lookup(c.byOperator[operator], arguments)
}

// Finds canonical declared identity without requiring concrete argument Types.
func (c *FunctionCatalog) DeclarationID(name functionutils.FunctionName, signature *declarations.DeclarationSignature) (DeclarationID, bool) {
	assertions.True(c != nil && c.byName != nil, "expected a constructed FunctionCatalog")
	for _, index := range c.byName[name] {
		if c.entries[index].Signature.Equal(signature) {
			return DeclarationID{catalog: c, index: index}, true
		}
	}
	return DeclarationID{}, false
}

// Returns the instantiated metadata after checking catalog ownership.
func (c *FunctionCatalog) Metadata(handle *FunctionHandle) (*functions.FunctionMetadata, error) {
	assertions.True(c != nil && c.byName != nil, "expected a constructed FunctionCatalog")
	assertions.True(handle != nil && handle.catalog != nil && handle.metadata != nil, "expected a constructed FunctionHandle")
	if handle.catalog != c {
		return nil, &CatalogError{category: IncompatibleHandle, cause: merr.WrapErrServiceInternalMsg("predicate_opt: handle belongs to another catalog")}
	}
	if handle.index < 0 || handle.index >= len(c.entries) {
		return nil, &CatalogError{category: UnknownHandle, cause: merr.WrapErrServiceInternalMsg("predicate_opt: unknown declaration entry")}
	}
	return handle.metadata, nil
}

// Reports arithmetic classification; handle ownership is a precondition.
func (c *FunctionCatalog) IsArithmeticFunction(handle *FunctionHandle) bool {
	if assertions.Enabled {
		c.assertHandle(handle)
	}
	op, ok := handle.metadata.Operator().Get()
	return ok && op.IsArithmeticOperator()
}

// Reports comparison classification; handle ownership is a precondition.
func (c *FunctionCatalog) IsComparisonFunction(handle *FunctionHandle) bool {
	if assertions.Enabled {
		c.assertHandle(handle)
	}
	op, ok := handle.metadata.Operator().Get()
	return ok && op.IsComparisonOperator()
}

// Scans all candidates so ambiguity cannot hide a later contract failure.
func (c *FunctionCatalog) lookup(candidates []int, arguments []*semantics.Type) (*FunctionHandle, error) {
	handle, failure := c.lookupWithPath(candidates, arguments, nil)
	if failure != nil {
		return nil, failure
	}
	return handle, nil
}

// Keeps recursion state local to one lookup; candidate refusal never hides a contract failure.
func (c *FunctionCatalog) lookupWithPath(candidates []int, arguments []*semantics.Type, path []int) (*FunctionHandle, *CatalogError) {
	assertions.True(c != nil && c.byName != nil, "expected a constructed FunctionCatalog")
	if assertions.Enabled {
		for _, argument := range arguments {
			assertions.True(argument != nil, "expected an actual Type")
		}
	}
	var selected *FunctionHandle
	var refusal *CatalogError
	matches := 0
	for _, index := range candidates {
		handle, failure := c.resolveCandidate(index, arguments, path)
		if failure != nil {
			if !failure.Unsupported() {
				return nil, failure
			}
			if refusal == nil || failure.category == AmbiguousLookup {
				refusal = failure
			}
			continue
		}
		if handle == nil {
			continue
		}
		// Keep scanning so later ambiguity or contract failures remain visible.
		matches++
		selected = handle
	}
	// Return the unique match, or the applicable refusal/ambiguity outcome.
	if matches == 0 {
		if refusal != nil {
			return nil, refusal
		}
		return nil, &CatalogError{category: UnsupportedLookup, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: no matching function declaration")}
	}
	if matches > 1 {
		return nil, &CatalogError{category: AmbiguousLookup, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: ambiguous function declarations")}
	}
	return selected, nil
}

// Resolves one candidate; nil handle and failure mean an ordinary binding mismatch.
func (c *FunctionCatalog) resolveCandidate(index int, arguments []*semantics.Type, path []int) (*FunctionHandle, *CatalogError) {
	// Bind once, or reuse dependency-free concrete metadata.
	handle := c.fixed[index]
	d := c.entries[index]
	var metadata *functions.FunctionMetadata
	var bindings *declarations.SignatureBindings
	if handle == nil {
		var matched bool
		bindings, matched = d.Signature.BindArguments(arguments)
		if !matched {
			return nil, nil
		}
		signature, check := functions.ResolveDeclarationSignature(d.Signature, bindings)
		if !check.Supported() {
			if check.Unsupported() {
				return nil, nil
			}
			return nil, &CatalogError{category: ContractViolation, cause: merr.Wrap(check.Err(), "predicate_opt: catalog declaration binding")}
		}
		metadata = functions.NewFunctionMetadata(signature, d.DisplayName, d.BuiltInName, d.Operator, d.NullPolicies)
	} else {
		metadata = handle.metadata
	}

	// Check call-site types and NULL policies before resolving dependencies.
	if check := metadata.ProbeFunctionBinding(arguments); !check.Supported() {
		if check.Unsupported() {
			return nil, nil
		}
		return nil, &CatalogError{category: ContractViolation, cause: merr.Wrap(check.Err(), "predicate_opt: catalog call binding")}
	}
	if handle != nil {
		return handle, nil
	}

	// Reject recursion and resolve every requirement before constructing a handle.
	if slices.Contains(path, index) {
		return nil, &CatalogError{category: ContractViolation, cause: merr.WrapErrServiceInternalMsg("predicate_opt: recursive operator dependency for %s", d.Name.Name)}
	}
	var dependencies []*FunctionHandle
	if requirements := d.Dependencies(); len(requirements) != 0 {
		resolved, failure := c.resolveDependencies(requirements, bindings, append(path, index))
		if failure != nil {
			return nil, failure
		}
		dependencies = resolved
	}
	return &FunctionHandle{catalog: c, index: index, metadata: metadata, dependencies: dependencies}, nil
}

// Resolves every requirement before publication; contract failures take precedence over refusal.
func (c *FunctionCatalog) resolveDependencies(requirements []declarations.OperatorDependency, bindings *declarations.SignatureBindings, path []int) ([]*FunctionHandle, *CatalogError) {
	handles := make([]*FunctionHandle, len(requirements))
	var refusal *CatalogError
	for i, requirement := range requirements {
		arguments, err := requirement.ResolveArguments(bindings)
		if err != nil {
			return nil, &CatalogError{category: ContractViolation, cause: merr.Wrapf(err, "predicate_opt: operator dependency %d", i)}
		}
		handle, failure := c.lookupWithPath(c.byOperator[requirement.Operator()], arguments, path)
		if failure != nil {
			wrapped := &CatalogError{category: failure.category, cause: merr.Wrapf(failure, "predicate_opt: operator dependency %d", i)}
			if !failure.Unsupported() {
				return nil, wrapped
			}
			if refusal == nil || failure.category == AmbiguousLookup {
				refusal = wrapped
			}
			continue
		}
		handles[i] = handle
	}
	if refusal != nil {
		return nil, refusal
	}
	return handles, nil
}

// Requires a valid owned handle for assertion-based classification queries.
func (c *FunctionCatalog) assertHandle(handle *FunctionHandle) {
	assertions.True(c != nil && c.byName != nil, "expected a constructed FunctionCatalog")
	assertions.True(handle != nil && handle.catalog == c && handle.metadata != nil, "expected an owned FunctionHandle")
	assertions.True(handle.index >= 0 && handle.index < len(c.entries), "expected a known declaration entry")
}
