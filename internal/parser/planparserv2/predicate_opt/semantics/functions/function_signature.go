package functions

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
)

// Describes complete argument and result Types for an implementation or call.
// Instances are immutable; the zero value is invalid.
type FunctionSignature struct {
	// Ordered descriptors in a privately owned slice.
	argumentTypes []*semantics.Type
	// Shared immutable result descriptor, including nullability.
	resultType *semantics.Type
}

// Copies the argument slice and shares valid immutable Types; nil Types assert.
// Nil and empty argument slices both describe a zero-argument function.
func NewFunctionSignature(arguments []*semantics.Type, result *semantics.Type) *FunctionSignature {
	assertions.True(result != nil, "expected a result Type")
	if assertions.Enabled {
		for _, argument := range arguments {
			assertions.True(argument != nil, "expected an argument Type")
		}
	}
	return &FunctionSignature{
		argumentTypes: append([]*semantics.Type(nil), arguments...),
		resultType:    result,
	}
}

// Returns an independent slice sharing immutable descriptors.
func (s *FunctionSignature) ArgumentTypes() []*semantics.Type {
	return append([]*semantics.Type(nil), s.argumentTypes...)
}

// Returns the fixed argument count.
func (s *FunctionSignature) ArgumentCount() int {
	return len(s.argumentTypes)
}

// Reads an argument descriptor without allocating; the index must be in range.
func (s *FunctionSignature) ArgumentTypeAt(index int) *semantics.Type {
	return s.argumentTypes[index]
}

// Returns the complete immutable result descriptor.
func (s *FunctionSignature) ResultType() *semantics.Type {
	return s.resultType
}

// Wraps a concrete signature in fixed declaration types without changing their constraints.
func DeclarationFromSignature(signature *FunctionSignature) *declarations.DeclarationSignature {
	arguments := make([]*declarations.TypeSignature, signature.ArgumentCount())
	for i := range arguments {
		arguments[i] = declarations.NewConcreteTypeSignature(signature.ArgumentTypeAt(i))
	}
	return declarations.NewDeclarationSignature(arguments, declarations.NewConcreteTypeSignature(signature.ResultType()))
}

// Resolves argument-inferred parameters into an implementation signature; NULL-policy binding is separate.
func BindDeclarationSignature(declaration *declarations.DeclarationSignature, arguments []*semantics.Type) (*FunctionSignature, error) {
	signature, check := ProbeDeclarationBinding(declaration, arguments)
	return signature, check.Err()
}

// Resolves a candidate while retaining failure codes and causes without constructing diagnostic errors.
func ProbeDeclarationBinding(declaration *declarations.DeclarationSignature, arguments []*semantics.Type) (*FunctionSignature, BindingCheck) {
	bindings, matched := declaration.BindArguments(arguments)
	if !matched {
		return nil, BindingCheck{code: DeclarationArgumentsMismatch}
	}
	return ResolveDeclarationSignature(declaration, bindings)
}

// Reconstructs a concrete signature from successful bindings shared with dependency resolution.
func ResolveDeclarationSignature(declaration *declarations.DeclarationSignature, bindings *declarations.SignatureBindings) (*FunctionSignature, BindingCheck) {
	parameters := make([]*semantics.Type, declaration.ArgumentCount())
	for i := range parameters {
		typ, err := bindings.Resolve(declaration.ArgumentAt(i))
		if err != nil {
			return nil, BindingCheck{code: DeclarationArgumentResolution, argument: i, cause: err}
		}
		parameters[i] = typ
	}
	result, err := bindings.Resolve(declaration.Result())
	if err != nil {
		return nil, BindingCheck{code: DeclarationResultResolution, cause: err}
	}
	// The resolved slice is already privately owned; no defensive copy is needed.
	return &FunctionSignature{argumentTypes: parameters, resultType: result}, BindingCheck{}
}
