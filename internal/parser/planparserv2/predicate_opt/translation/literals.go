package translation

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Copies a native scalar only when it fits its contextual domain exactly.
// Shape/domain mismatches remain asserted construction preconditions.
func translateLiteral(source *planpb.GenericValue, typ *semantics.Type, templateName string) (expressions.Expression, error) {
	assertions.True(source != nil && source.Val != nil, "expected a present native value")
	assertions.True(typ != nil, "expected a complete literal Type")
	var value *semantics.Value
	switch payload := source.Val.(type) {
	case *planpb.GenericValue_BoolVal:
		assertions.True(payload != nil, "expected a Boolean payload")
		value = semantics.NewBool(typ, payload.BoolVal)
	case *planpb.GenericValue_Int64Val:
		assertions.True(payload != nil, "expected an integer payload")
		if width, integer := typ.IntegerWidth(); integer && width < 64 {
			limit := int64(1) << (width - 1)
			if payload.Int64Val < -limit || payload.Int64Val >= limit {
				return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: integer literal exceeds contextual width")
			}
		}
		if typ.Kind() == schemapb.DataType_Timestamptz {
			value = semantics.NewTimestamptz(typ, payload.Int64Val)
		} else {
			value = semantics.NewInteger(typ, payload.Int64Val)
		}
	case *planpb.GenericValue_FloatVal:
		assertions.True(payload != nil, "expected a floating-point payload")
		literal := payload.FloatVal
		if width, floating := typ.FloatWidth(); floating && width == 32 && !math.IsNaN(literal) && float64(float32(literal)) != literal {
			return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: floating literal exceeds contextual width")
		}
		value = semantics.NewFloat(typ, literal)
	case *planpb.GenericValue_StringVal:
		assertions.True(payload != nil, "expected a string payload")
		if bound, bounded := typ.MaxBytes(); bounded && uint64(len(payload.StringVal)) > bound {
			return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: string literal exceeds contextual byte bound")
		}
		value = semantics.NewVarChar(typ, payload.StringVal)
	default:
		return nil, merr.Wrapf(merr.ErrServiceUnimplemented, "predicate translation: unsupported literal payload %T", source.Val)
	}
	if !expressions.LiteralEncodable(value) {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: unsupported native literal encoding")
	}
	if templateName != "" {
		return expressions.NewTemplateLiteralExpression(value, templateName), nil
	}
	return expressions.NewLiteralExpression(value), nil
}

// Segcore casts comparison bounds and IN candidates to the referenced field's
// execution width. Keep the native payload intact for fallback, and do not
// apply this conversion to arithmetic results or unconstrained literals.
func translateFieldLiteral(source *planpb.GenericValue, fieldType *semantics.Type, templateName string) (expressions.Expression, error) {
	if fieldType.Kind() == schemapb.DataType_Float {
		if payload, ok := source.GetVal().(*planpb.GenericValue_FloatVal); ok {
			narrowed := float64(float32(payload.FloatVal))
			if narrowed != payload.FloatVal {
				source = &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: narrowed}}
			}
		}
	}
	return translateInlineLiteral(source, fieldType, templateName)
}

// Materializes an inline present value in the field domain, removing only outer nullability.
func translateInlineLiteral(source *planpb.GenericValue, fieldType *semantics.Type, templateName string) (expressions.Expression, error) {
	assertions.True(fieldType != nil, "expected a resolved field Type")
	if fieldType.IsUnion() {
		var literalType *semantics.Type
		switch source.GetVal().(type) {
		case *planpb.GenericValue_Int64Val:
			literalType = semantics.Int64Type
		case *planpb.GenericValue_FloatVal:
			literalType = semantics.Float64Type
		case *planpb.GenericValue_StringVal:
			literalType = semantics.NewVarCharType(nil, false)
		case *planpb.GenericValue_BoolVal:
			literalType = semantics.BoolType
		}
		if literalType == nil || !fieldType.AcceptsAlternative(literalType) {
			return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: literal is outside contextual union")
		}
		return translateLiteral(source, literalType, templateName)
	}
	return translateLiteral(source, fieldType.WithNullability(false), templateName)
}

// Supplies the parser's default numeric literal domain when no contextual Type is provided.
func numericLiteralType(source *planpb.GenericValue) (*semantics.Type, error) {
	assertions.True(source != nil && source.Val != nil, "expected a present numeric value")
	switch source.Val.(type) {
	case *planpb.GenericValue_Int64Val:
		return semantics.Int64Type, nil
	case *planpb.GenericValue_FloatVal:
		return semantics.Float64Type, nil
	default:
		return nil, unavailableType("literal requires contextual typing")
	}
}
