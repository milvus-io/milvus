// Package declarations defines immutable type syntax for function declarations.
package declarations

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Identifies a fixed domain, constructor or whole-type variable; zero is invalid.
type SignatureKind uint8

const (
	ConcreteSignatureKind SignatureKind = iota + 1
	ParameterizedSignatureKind
	TypeVariableSignatureKind
)

// Describes an immutable fixed domain, type constructor or whole-type variable.
// Instances require construction; the zero value is invalid.
type TypeSignature struct {
	// Selects the active representation.
	kind SignatureKind
	// Shared descriptor for a fixed domain.
	typ *semantics.Type
	// Shared immutable base Type for the parameterized representation.
	base *semantics.Type
	// Ordered parameters in privately owned storage.
	parameters []TypeSignatureParameter
	// Declaration-local name for a whole-type variable.
	variable string
	// Declared outer nullability of a constructor or variable occurrence.
	nullable bool
}

// Shares a valid immutable Type without changing its constraints.
func NewConcreteTypeSignature(typ *semantics.Type) *TypeSignature {
	assertions.True(typ != nil, "expected a concrete Type")
	return &TypeSignature{kind: ConcreteSignatureKind, typ: typ}
}

// Stores declaration syntax, asserting that parameters match the base type grammar.
// The base and parameters must be constructed.
func NewParameterizedTypeSignature(base *semantics.Type, parameters []TypeSignatureParameter, nullable bool) *TypeSignature {
	assertions.True(base != nil, "expected a base Type")
	if assertions.Enabled {
		switch base.Kind() {
		case schemapb.DataType_VarChar:
			assertions.True(len(parameters) == 1, "expected one VarChar parameter")
			kind := parameters[0].kind
			assertions.True(kind == LiteralParameterKind || kind == VariableParameterKind || kind == UnboundedParameterKind, "expected a literal, variable or unbounded VarChar parameter")
		case schemapb.DataType_Array:
			assertions.True(len(parameters) == 1 && parameters[0].kind == TypeParameterKind, "expected one array type parameter")
		case schemapb.DataType_Struct:
			names := make(map[string]bool)
			for _, parameter := range parameters {
				assertions.True(parameter.kind == NamedTypeParameterKind, "expected a named struct type parameter")
				assertions.True(!names[parameter.name], "expected unique struct field names")
				names[parameter.name] = true
			}
		case schemapb.DataType_Bool, schemapb.DataType_Int8, schemapb.DataType_Int16,
			schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Float,
			schemapb.DataType_Double, schemapb.DataType_JSON, schemapb.DataType_Timestamptz:
			assertions.True(len(parameters) == 0, "expected no scalar type parameters")
		default:
			assertions.True(false, "unsupported type signature base")
		}
	}
	return &TypeSignature{
		kind: ParameterizedSignatureKind, base: base,
		parameters: append([]TypeSignatureParameter(nil), parameters...), nullable: nullable,
	}
}

// Creates a whole-type variable with declaration-owned occurrence nullability.
func NewTypeVariableSignature(name string, nullable bool) *TypeSignature {
	assertions.True(name != "", "expected a nonempty type variable name")
	return &TypeSignature{kind: TypeVariableSignatureKind, variable: name, nullable: nullable}
}

// Returns the active signature representation.
func (s *TypeSignature) Kind() SignatureKind {
	return s.kind
}

// Returns declared outer nullability.
func (s *TypeSignature) Nullability() bool {
	if s.Kind() == ConcreteSignatureKind {
		return s.typ.Nullable()
	}
	return s.nullable
}

// Returns the shared fixed domain; requires a concrete signature.
func (s *TypeSignature) Type() *semantics.Type {
	assertions.True(s.kind == ConcreteSignatureKind, "expected a concrete type signature")
	return s.typ
}

// Returns the shared base Type; requires a parameterized signature.
func (s *TypeSignature) Base() *semantics.Type {
	assertions.True(s.kind == ParameterizedSignatureKind, "expected a parameterized type signature")
	return s.base
}

// Returns an independent parameter slice; requires a parameterized signature.
func (s *TypeSignature) Parameters() []TypeSignatureParameter {
	assertions.True(s.kind == ParameterizedSignatureKind, "expected a parameterized type signature")
	return append([]TypeSignatureParameter(nil), s.parameters...)
}

// Reads the declaration-local name; requires a whole-type variable.
func (s *TypeSignature) Variable() string {
	assertions.True(s.kind == TypeVariableSignatureKind, "expected a type variable signature")
	return s.variable
}

// Separates whole-type and literal variable namespaces within a declaration.
type signatureVariable struct {
	// Case-sensitive name local to the declaration.
	name string
	// True for whole-type variables; false for literal variables.
	isType bool
}

// Visits variables through nested and named signatures, trusting constructed parameter invariants.
func (signature *TypeSignature) visitVariables(visit func(signatureVariable)) {
	switch signature.kind {
	case ConcreteSignatureKind:
		return
	case TypeVariableSignatureKind:
		visit(signatureVariable{name: signature.variable, isType: true})
	case ParameterizedSignatureKind:
		for _, parameter := range signature.parameters {
			switch parameter.kind {
			case VariableParameterKind:
				visit(signatureVariable{name: parameter.variable})
			case TypeParameterKind, NamedTypeParameterKind:
				parameter.typ.visitVariables(visit)
			}
		}
	}
}
