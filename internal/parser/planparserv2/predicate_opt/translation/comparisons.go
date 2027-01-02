package translation

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Constructs an ordinary comparison with field-first operands and catalog-derived effective typing.
func (t *Translator) translateUnaryRange(context translatorContext, expectedType *semantics.Type) (expressions.Expression, error) {
	source := context.expr.GetUnaryRangeExpr()
	assertions.True(source != nil, "expected a unary range payload")
	operator, err := comparisonOperator(source.Op)
	if err != nil {
		return nil, err
	}
	assertions.True(len(source.ExtraValues) == 0, "expected an ordinary comparison without extra values")
	// Preserve ordinary empty-array comparisons just like array length checks.
	// They need no scalar overload, and must not block sibling rewrites.
	column, array := source.GetColumnInfo(), source.GetValue().GetArrayVal()
	if column.GetDataType() == schemapb.DataType_Array && !column.GetIsElementLevel() && len(column.GetNestedPath()) == 0 &&
		(source.Op == planpb.OpType_Equal || source.Op == planpb.OpType_NotEqual) &&
		array.GetSameType() && len(array.GetArray()) == 0 {
		field, err := t.resolveColumn(column)
		if err != nil {
			return nil, err
		}
		typ := semantics.BoolType.WithNullability(field.Nullable)
		return expressions.NewOpaqueExpression(context.expr, typ, "empty array comparison"), nil
	}
	reference, err := t.translateReference(source.ColumnInfo, nil, context)
	if err != nil {
		return nil, err
	}
	literal, err := translateFieldLiteral(source.Value, reference.Type(), source.TemplateVariableName)
	if err != nil {
		return nil, err
	}
	return t.bindComparison(operator, reference, literal, expectedType, context.expr)
}

// Resolves two columns in native order without casts or implicit widening.
func (t *Translator) translateCompare(context translatorContext, expectedType *semantics.Type) (expressions.Expression, error) {
	source := context.expr.GetCompareExpr()
	assertions.True(source != nil, "expected a column comparison payload")
	operator, err := comparisonOperator(source.Op)
	if err != nil {
		return nil, err
	}
	left, err := t.translateReference(source.LeftColumnInfo, nil, context)
	if err != nil {
		return nil, err
	}
	right, err := t.translateReference(source.RightColumnInfo, nil, context)
	if err != nil {
		return nil, err
	}
	return t.bindComparison(operator, left, right, expectedType, context.expr)
}

// Binds admitted scalar domains and constructs a call with the catalog's effective result Type.
func (t *Translator) bindComparison(operator functionutils.OperatorType, left, right expressions.Expression, expectedType *semantics.Type, source *planpb.Expr) (expressions.Expression, error) {
	call, err := t.bindComparisonCall(operator, left, right, expectedType)
	if missingOverload(err) {
		typ := semantics.BoolType.WithNullability(left.Type().Nullable() || right.Type().Nullable())
		return expressions.NewOpaqueExpression(source, typ, "comparison without overload"), nil
	}
	return call, err
}

// Binds a comparison without choosing the enclosing native preservation boundary.
func (t *Translator) bindComparisonCall(operator functionutils.OperatorType, left, right expressions.Expression, expectedType *semantics.Type) (expressions.Expression, error) {
	if !left.Type().EqualIgnoringOuterNullability(right.Type()) && !functions.IsUnionNumericComparison(operator, left.Type(), right.Type()) {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: comparison requires matching operand domains")
	}
	if left.Type().Kind() == schemapb.DataType_Bool &&
		operator != functionutils.Equal && operator != functionutils.NotEqual {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: ordered Bool comparison is unsupported")
	}
	if assertions.Enabled {
		assertions.True(expectedType == nil || semantics.BoolType.EqualIgnoringOuterNullability(expectedType), "expected comparison result Type consistent with operands")
	}
	handle, err := t.functions.ComparisonFunction(operator, left.Type(), right.Type())
	if err != nil {
		return nil, err
	}
	call, err := expressions.NewCallExpression(t.functions, handle, []expressions.Expression{left, right})
	if err != nil {
		return nil, err
	}
	return call, nil
}

// Maps native comparison codes explicitly, preserving operand direction.
func comparisonOperator(operator planpb.OpType) (functionutils.OperatorType, error) {
	switch operator {
	case planpb.OpType_Equal:
		return functionutils.Equal, nil
	case planpb.OpType_NotEqual:
		return functionutils.NotEqual, nil
	case planpb.OpType_LessThan:
		return functionutils.LessThan, nil
	case planpb.OpType_LessEqual:
		return functionutils.LessThanOrEqual, nil
	case planpb.OpType_GreaterThan:
		return functionutils.GreaterThan, nil
	case planpb.OpType_GreaterEqual:
		return functionutils.GreaterThanOrEqual, nil
	default:
		return 0, merr.Wrapf(merr.ErrServiceUnimplemented, "predicate translation: unsupported comparison operator %s", operator)
	}
}
