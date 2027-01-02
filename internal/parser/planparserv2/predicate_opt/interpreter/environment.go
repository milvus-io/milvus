package interpreter

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Resolves stable immutable bindings by reference identity, never by display name.
// Bindings use field/path/element identity in the caller's domain; absence, present typed NULL and errors are separate outcomes.
type Environment interface {
	Lookup(reference *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error)
}

// Resolves a binding with exact declared Type; present Values must be constructed and nonnil.
func ResolveReference(environment Environment, reference *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
	assertions.True(environment != nil && reference != nil, "expected an environment and reference")
	result, err := environment.Lookup(reference)
	if err != nil {
		return utils.Optional[*semantics.Value]{}, err
	}
	value, present := result.Get()
	if !present {
		return result, nil
	}
	assertions.True(value != nil, "expected a constructed binding")
	if !value.Type().Equal(reference.Type()) {
		return utils.Optional[*semantics.Value]{}, interpreterError(InvalidBinding, "interpreter: reference binding Type mismatch", nil)
	}
	return result, nil
}
