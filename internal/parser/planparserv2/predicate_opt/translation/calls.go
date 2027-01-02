package translation

import (
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Identifies native named declarations; registrations use parser-normalized names.
const NativeFunctionNamespace = "milvus"

// Marks missing typing information independently of the shared unsupported error code.
type unavailableTypeError struct{ cause error }

// Returns the typing diagnostic.
func (e *unavailableTypeError) Error() string { return e.cause.Error() }

// Preserves the underlying Milvus error.
func (e *unavailableTypeError) Unwrap() error { return e.cause }

// Reports a gap that an enclosing call's use context may resolve.
func unavailableType(reason string) error {
	return &unavailableTypeError{cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: "+reason)}
}

// Resolves effective call typing; a Boolean expected Type supplies predicate context, not nonnullability.
func (t *Translator) translateCall(context translatorContext, expectedType *semantics.Type) (expressions.Expression, error) {
	source := context.expr
	node := source.GetCallExpr()
	name := functionutils.NewFunctionName(NativeFunctionNamespace, node.FunctionName)
	arguments := make([]*semantics.Type, len(node.FunctionParameters))
	typed := true
	for i, parameter := range node.FunctionParameters {
		argument, err := t.fromExpr(parameter, nil, context)
		if err != nil {
			var unavailable *unavailableTypeError
			if errors.As(err, &unavailable) {
				typed = false
				continue
			}
			return nil, err
		}
		arguments[i] = argument.Type()
	}
	if typed {
		handle, err := t.functions.LookupFunction(name, arguments)
		if err == nil {
			metadata, err := t.functions.Metadata(handle)
			if err != nil {
				return nil, err
			}
			effective, err := metadata.BindFunctionSignature(arguments)
			if err != nil {
				return nil, err
			}
			typ := effective.ResultType()
			if expectedType != nil && semantics.BoolType.EqualIgnoringOuterNullability(expectedType) {
				if !semantics.BoolType.EqualIgnoringOuterNullability(typ) {
					return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: function result is not Boolean")
				}
			} else if assertions.Enabled {
				assertions.True(expectedType == nil || expectedType.Equal(typ), "expected contextual Type consistent with resolved call")
			}
			return expressions.NewOpaqueExpression(source, typ, node.FunctionName), nil
		}
		if !missingOverload(err) {
			return nil, err
		}
	}
	if expectedType == nil {
		return nil, unavailableType("cannot type function " + node.FunctionName)
	}
	if semantics.BoolType.EqualIgnoringOuterNullability(expectedType) {
		return preserveOpaquePredicate(source, nil, node.FunctionName), nil
	}
	return expressions.NewOpaqueExpression(source, expectedType, node.FunctionName), nil
}
