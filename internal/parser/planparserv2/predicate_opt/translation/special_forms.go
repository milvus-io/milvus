package translation

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Constructs a scalar IN predicate while preserving candidate order and duplicates.
func (t *Translator) translateTerm(context translatorContext, expectedType *semantics.Type) (expressions.Expression, error) {
	source := context.expr.GetTermExpr()
	assertions.True(source != nil, "expected a term payload")
	if source.IsInField || len(source.Values) == 0 {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: reverse or empty IN predicate is unsupported")
	}
	reference, err := t.translateReference(source.ColumnInfo, nil, context)
	if err != nil {
		return nil, err
	}
	if assertions.Enabled {
		assertions.True(expectedType == nil || semantics.BoolType.EqualIgnoringOuterNullability(expectedType), "expected IN predicate result Type consistent with target")
	}
	arguments := make([]expressions.Expression, 1, len(source.Values)+1)
	arguments[0] = reference
	candidateType := reference.Type()
	if !candidateType.IsUnion() {
		candidateType = candidateType.WithNullability(false)
	}
	for _, value := range source.Values {
		literal, err := translateFieldLiteral(value, candidateType, source.TemplateVariableName)
		if err != nil {
			return nil, err
		}
		arguments = append(arguments, literal)
	}
	return expressions.NewBoundInExpression(arguments, source.TemplateVariableName), nil
}

// Constructs a plain-column NULL test, representing IS NOT NULL as NOT(IS_NULL).
func (t *Translator) translateNull(context translatorContext, expectedType *semantics.Type) (expressions.Expression, error) {
	source := context.expr.GetNullExpr()
	assertions.True(source != nil, "expected a null-test payload")
	if assertions.Enabled {
		assertions.True(expectedType == nil || semantics.BoolType.EqualIgnoringOuterNullability(expectedType), "expected a nonnullable Bool null-test result")
	}
	if source.Op != planpb.NullExpr_IsNull && source.Op != planpb.NullExpr_IsNotNull {
		return nil, merr.Wrapf(merr.ErrServiceUnimplemented, "predicate translation: unsupported null operator %s", source.Op)
	}
	reference, err := t.translateReference(source.ColumnInfo, nil, context)
	if err != nil {
		return nil, err
	}
	isNull := expressions.NewSpecialFormExpression(expressions.IsNull, []expressions.Expression{reference})
	if source.Op == planpb.NullExpr_IsNull {
		return isNull, nil
	}
	not := expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{isNull})
	return not, nil
}
