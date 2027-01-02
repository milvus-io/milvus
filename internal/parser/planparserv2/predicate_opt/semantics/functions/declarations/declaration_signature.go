package declarations

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Describes immutable argument and result signatures in one declaration-local variable scope.
// Instances require construction; the zero value is invalid.
type DeclarationSignature struct {
	// Ordered signatures in privately owned storage.
	arguments []*TypeSignature
	// Shared result signature whose variables occur in the arguments.
	result *TypeSignature
}

// Copies arguments and asserts that every result variable can be inferred from them.
func NewDeclarationSignature(arguments []*TypeSignature, result *TypeSignature) *DeclarationSignature {
	assertions.True(result != nil, "expected a result type signature")
	if assertions.Enabled {
		parameters := make(map[signatureVariable]bool)
		for _, argument := range arguments {
			assertions.True(argument != nil, "expected an argument type signature")
			argument.visitVariables(func(name signatureVariable) { parameters[name] = true })
		}
		result.visitVariables(func(name signatureVariable) {
			assertions.True(parameters[name], "result variable must occur in declaration arguments")
		})
	}
	return &DeclarationSignature{arguments: append([]*TypeSignature(nil), arguments...), result: result}
}

// Matches arguments against privately owned signatures without copying their slice.
func (s *DeclarationSignature) BindArguments(actual []*semantics.Type) (*SignatureBindings, bool) {
	return BindTypeSignatures(s.arguments, actual)
}

// Returns an independent slice sharing immutable signatures.
func (s *DeclarationSignature) Arguments() []*TypeSignature {
	return append([]*TypeSignature(nil), s.arguments...)
}

// Returns the fixed argument count.
func (s *DeclarationSignature) ArgumentCount() int {
	return len(s.arguments)
}

// Reads an argument signature without allocating; the index must be in range.
func (s *DeclarationSignature) ArgumentAt(index int) *TypeSignature {
	return s.arguments[index]
}

// Returns the shared result signature.
func (s *DeclarationSignature) Result() *TypeSignature {
	return s.result
}

// Compares signatures modulo one bijective variable renaming across arguments and result.
func (s *DeclarationSignature) Equal(other *DeclarationSignature) bool {
	return s.equal(other, make(map[signatureVariable]signatureVariable))
}

// Extends a shared renaming for comparisons that also include declaration dependencies.
func (s *DeclarationSignature) equal(other *DeclarationSignature, forward map[signatureVariable]signatureVariable) bool {
	if len(s.arguments) != len(other.arguments) {
		return false
	}
	for i, argument := range s.arguments {
		if !equalSignature(argument, other.arguments[i], forward) {
			return false
		}
	}
	return equalSignature(s.result, other.result, forward)
}

// Compares signature variants under a shared variable renaming.
func equalSignature(left, right *TypeSignature, forward map[signatureVariable]signatureVariable) bool {
	if left.kind != right.kind {
		return false
	}
	switch left.kind {
	case ConcreteSignatureKind:
		return left.typ.Equal(right.typ)
	case TypeVariableSignatureKind:
		return left.nullable == right.nullable && equalVariable(
			signatureVariable{name: left.variable, isType: true},
			signatureVariable{name: right.variable, isType: true}, forward)
	case ParameterizedSignatureKind:
		return equalParameterizedSignature(left, right, forward)
	default:
		assertions.True(false, "unexpected type signature kind")
		return false
	}
}

// Compares constructor constraints and recursively matches their ordered parameters.
func equalParameterizedSignature(left, right *TypeSignature, forward map[signatureVariable]signatureVariable) bool {
	if left.base.Kind() != right.base.Kind() || left.nullable != right.nullable || len(left.parameters) != len(right.parameters) {
		return false
	}
	for i, p := range left.parameters {
		q := right.parameters[i]
		if p.kind != q.kind {
			return false
		}
		switch p.kind {
		case LiteralParameterKind:
			if p.number != q.number {
				return false
			}
		case VariableParameterKind:
			if !equalVariable(signatureVariable{name: p.variable}, signatureVariable{name: q.variable}, forward) {
				return false
			}
		case NamedTypeParameterKind, TypeParameterKind:
			if p.name != q.name || !equalSignature(p.typ, q.typ, forward) {
				return false
			}
		}
	}
	return true
}

// Extends a bijective renaming without crossing variable namespaces.
func equalVariable(left, right signatureVariable, forward map[signatureVariable]signatureVariable) bool {
	if previous, exists := forward[left]; exists {
		return previous == right
	}
	for _, previous := range forward {
		if previous == right {
			return false
		}
	}
	forward[left] = right
	return true
}
