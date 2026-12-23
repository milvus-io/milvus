package translation

import (
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Gives each binder occurrence its own identity, retaining unsupported bodies as one native region.
func (t *Translator) translateMatch(context translatorContext, expectedType *semantics.Type) (expressions.Expression, error) {
	source := context.expr
	assertions.True(expectedType == nil || semantics.BoolType.EqualIgnoringOuterNullability(expectedType), "expected a Boolean MATCH result")
	mode := source.GetMatchExpr().MatchType
	assertions.True(mode >= planpb.MatchType_MatchAll && mode <= planpb.MatchType_MatchExact, "expected a valid MATCH mode")
	context.fieldScopeId = new(expressions.FieldScopeId)
	predicate, err := t.fromExpr(source.GetMatchExpr().Predicate, semantics.BoolType, context)
	if err != nil {
		if errors.Is(err, merr.ErrServiceUnimplemented) {
			return preserveOpaquePredicate(source, expectedType, "unsupported MATCH body"), nil
		}
		return nil, err
	}
	return expressions.NewMatchExpression(source, predicate, context.fieldScopeId), nil
}
