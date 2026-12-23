package translation

import (
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Opens an admitted native TextMatch on a plain scalar text column; unsupported payloads stay opaque.
func (t *Translator) translateTextMatch(context translatorContext, expectedType *semantics.Type) (expressions.Expression, error) {
	source := context.expr
	node := source.GetUnaryRangeExpr()
	preserve := func() (expressions.Expression, error) {
		return preserveOpaquePredicate(source, expectedType, "text predicate"), nil
	}
	assertions.True(node.ColumnInfo != nil && node.Value != nil, "expected a bound text predicate")
	if node.ColumnInfo.IsElementLevel || len(node.ColumnInfo.NestedPath) != 0 || context.fieldScopeId != nil {
		return preserve()
	}
	if node.ColumnInfo.DataType != schemapb.DataType_VarChar && node.ColumnInfo.DataType != schemapb.DataType_String {
		return preserve()
	}
	if source.IsTemplate || node.TemplateVariableName != "" {
		return preserve()
	}
	if len(source.ProtoReflect().GetUnknown()) != 0 || len(node.ProtoReflect().GetUnknown()) != 0 {
		return preserve()
	}
	literal, ok := node.Value.Val.(*planpb.GenericValue_StringVal)
	assertions.True(ok, "expected a string text value")
	for _, option := range node.ExtraValues {
		if option == nil || len(option.ProtoReflect().GetUnknown()) != 0 {
			return preserve()
		}
	}
	reference, err := t.translateReference(node.ColumnInfo, nil, context)
	if errors.Is(err, merr.ErrServiceUnimplemented) {
		return preserve()
	}
	if err != nil {
		return nil, err
	}
	textReference, ok := reference.(*expressions.ReferenceExpression)
	assertions.True(ok && textReference.Type().Kind() == schemapb.DataType_VarChar, "expected a scalar text reference")
	if assertions.Enabled {
		assertions.True(expectedType == nil || semantics.BoolType.EqualIgnoringOuterNullability(expectedType), "expected a Boolean text predicate result Type")
	}
	return expressions.NewTextMatchExpression(planpb.OpType_TextMatch, textReference, literal.StringVal, node.ExtraValues), nil
}
