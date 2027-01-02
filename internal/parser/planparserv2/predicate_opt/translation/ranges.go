package translation

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Expands a numeric range into lower then upper comparisons, sharing one immutable reference.
func (t *Translator) translateBinaryRange(context translatorContext, expectedType *semantics.Type) (expressions.Expression, error) {
	source := context.expr
	node := source.GetBinaryRangeExpr()
	assertions.True(node != nil && node.LowerValue != nil && node.UpperValue != nil, "expected populated range operands")
	reference, err := t.translateReference(node.ColumnInfo, nil, context)
	if err != nil {
		return nil, err
	}
	_, integer := reference.Type().IntegerWidth()
	integer = integer || reference.Type().Kind() == schemapb.DataType_Timestamptz
	_, floating := reference.Type().FloatWidth()
	textual := reference.Type().Kind() == schemapb.DataType_VarChar
	mixed := reference.Type().IsJSONNumeric()
	if !integer && !floating && !textual && !mixed {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: range requires a known numeric or VARCHAR domain")
	}
	typ := semantics.BoolType.WithNullability(reference.Type().Nullable())
	if assertions.Enabled {
		assertions.True(expectedType == nil || semantics.BoolType.EqualIgnoringOuterNullability(expectedType), "expected range result Type consistent with its field")
	}
	if !rangeBoundSupported(node.LowerValue, reference.Type()) || !rangeBoundSupported(node.UpperValue, reference.Type()) {
		return expressions.NewOpaqueExpression(source, typ, "range with native-only bounds"), nil
	}
	// Validate the source interval before field conversion. Distinct endpoints
	// may round to the same FLOAT even for a valid strict interval.
	if assertions.Enabled && !mixed {
		var ordered, equal bool
		switch {
		case integer:
			ordered, equal = node.LowerValue.GetInt64Val() <= node.UpperValue.GetInt64Val(), node.LowerValue.GetInt64Val() == node.UpperValue.GetInt64Val()
		case floating:
			ordered, equal = node.LowerValue.GetFloatVal() <= node.UpperValue.GetFloatVal(), node.LowerValue.GetFloatVal() == node.UpperValue.GetFloatVal()
		default:
			ordered, equal = node.LowerValue.GetStringVal() <= node.UpperValue.GetStringVal(), node.LowerValue.GetStringVal() == node.UpperValue.GetStringVal()
		}
		assertions.True(ordered && (!equal || (node.LowerInclusive && node.UpperInclusive)), "expected ordered range endpoints")
	}
	lower, upper := functionutils.GreaterThan, functionutils.LessThan
	if node.LowerInclusive {
		lower = functionutils.GreaterThanOrEqual
	}
	if node.UpperInclusive {
		upper = functionutils.LessThanOrEqual
	}
	operators := [2]functionutils.OperatorType{lower, upper}
	templateNames := [2]string{node.LowerTemplateVariableName, node.UpperTemplateVariableName}
	children := make([]expressions.Expression, 0, 2)
	for i, bound := range []*planpb.GenericValue{node.LowerValue, node.UpperValue} {
		literal, err := translateFieldLiteral(bound, reference.Type(), templateNames[i])
		if err != nil {
			return nil, err
		}
		call, err := t.bindComparisonCall(operators[i], reference, literal, typ)
		if err != nil {
			if missingOverload(err) {
				return expressions.NewOpaqueExpression(source, typ, "range without comparison overload"), nil
			}
			return nil, err
		}
		children = append(children, call)
	}
	logical := expressions.NewLogicalExpression(expressions.And, children)
	return logical, nil
}

// Admit bounds supported by field-literal translation; NaN cannot order a range.
func rangeBoundSupported(value *planpb.GenericValue, typ *semantics.Type) bool {
	assertions.True(value.Val != nil, "expected a present range bound")
	if typ.IsJSONNumeric() {
		switch payload := value.Val.(type) {
		case *planpb.GenericValue_Int64Val:
			return true
		case *planpb.GenericValue_FloatVal:
			return !math.IsNaN(payload.FloatVal)
		default:
			return false
		}
	}
	if width, integer := typ.IntegerWidth(); integer || typ.Kind() == schemapb.DataType_Timestamptz {
		payload, ok := value.Val.(*planpb.GenericValue_Int64Val)
		assertions.True(ok && payload != nil, "expected an integer range bound")
		if width == 64 || typ.Kind() == schemapb.DataType_Timestamptz {
			return true
		}
		limit := int64(1) << (width - 1)
		return payload.Int64Val >= -limit && payload.Int64Val < limit
	}
	if typ.Kind() == schemapb.DataType_VarChar {
		_, ok := value.Val.(*planpb.GenericValue_StringVal)
		assertions.True(ok, "expected a VARCHAR range bound")
		return true
	}
	if _, integer := value.Val.(*planpb.GenericValue_Int64Val); integer {
		return false
	}
	payload, ok := value.Val.(*planpb.GenericValue_FloatVal)
	assertions.True(ok && payload != nil, "expected a floating-point range bound")
	return !math.IsNaN(payload.FloatVal)
}
