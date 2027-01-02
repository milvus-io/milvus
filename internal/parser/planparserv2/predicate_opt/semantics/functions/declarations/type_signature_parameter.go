package declarations

import "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"

// Identifies a literal, variable, unbounded, nested or named parameter; zero is invalid.
type ParameterKind uint8

const (
	LiteralParameterKind ParameterKind = iota + 1
	VariableParameterKind
	UnboundedParameterKind
	TypeParameterKind
	NamedTypeParameterKind
)

// Represents one immutable literal or type argument in declaration syntax.
type TypeSignatureParameter struct {
	// Selects the active alternative.
	kind ParameterKind
	// Finite value for the literal alternative; its meaning belongs to the base type.
	number uint64
	// Declaration-local name for the variable alternative.
	variable string
	// Shared nested signature for type and named-type alternatives.
	typ *TypeSignature
	// Field name for the named-type alternative.
	name string
}

// Creates a finite literal, including zero and the maximum uint64 value.
func LiteralParameter(number uint64) TypeSignatureParameter {
	return TypeSignatureParameter{kind: LiteralParameterKind, number: number}
}

// Creates a declaration-scoped variable with a nonempty, case-sensitive name.
func VariableParameter(name string) TypeSignatureParameter {
	assertions.True(name != "", "expected a nonempty literal parameter name")
	return TypeSignatureParameter{kind: VariableParameterKind, variable: name}
}

// Creates explicit unboundedness without reserving a finite numeric value.
func UnboundedParameter() TypeSignatureParameter {
	return TypeSignatureParameter{kind: UnboundedParameterKind}
}

// Returns the active parameter alternative.
func (p TypeSignatureParameter) Kind() ParameterKind { return p.kind }

// Reads the finite value; requires a literal parameter.
func (p TypeSignatureParameter) Literal() uint64 {
	assertions.True(p.kind == LiteralParameterKind, "expected a literal parameter")
	return p.number
}

// Reads the scoped name; requires a variable parameter.
func (p TypeSignatureParameter) Variable() string {
	assertions.True(p.kind == VariableParameterKind, "expected a variable parameter")
	return p.variable
}

// Shares a nested signature as a type argument.
func TypeParameter(typ *TypeSignature) TypeSignatureParameter {
	assertions.True(typ != nil, "expected a type signature")
	return TypeSignatureParameter{kind: TypeParameterKind, typ: typ}
}

// Associates a nonempty field name with a shared nested signature.
func NamedTypeParameter(name string, typ *TypeSignature) TypeSignatureParameter {
	assertions.True(typ != nil, "expected a type signature")
	assertions.True(name != "", "expected a nonempty field name")
	return TypeSignatureParameter{kind: NamedTypeParameterKind, typ: typ, name: name}
}

// Reads a nested signature; requires a type or named-type parameter.
func (p TypeSignatureParameter) Type() *TypeSignature {
	assertions.True(p.kind == TypeParameterKind || p.kind == NamedTypeParameterKind, "expected a type parameter")
	return p.typ
}

// Reads the field name; requires a named-type parameter.
func (p TypeSignatureParameter) Name() string {
	assertions.True(p.kind == NamedTypeParameterKind, "expected a named type parameter")
	return p.name
}
