package translation

import (
	"math"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/exprutil"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Opens admitted physical-array predicates; unsupported payloads retain their native boundary.
func (t *Translator) translateArrayContainment(context translatorContext, expectedType *semantics.Type) (expressions.Expression, error) {
	source := context.expr
	node := source.GetJsonContainsExpr()
	preserve := func() (expressions.Expression, error) {
		return preserveOpaquePredicate(source, expectedType, "contains"), nil
	}
	if len(source.ProtoReflect().GetUnknown()) != 0 || len(node.ProtoReflect().GetUnknown()) != 0 {
		return preserve()
	}
	column := node.ColumnInfo
	if column.DataType != schemapb.DataType_Array || column.IsElementLevel || len(column.NestedPath) != 0 || context.fieldScopeId != nil {
		return preserve()
	}
	name, supported := containmentFunction(node.Op)
	if !supported {
		return preserve()
	}
	reference, err := t.containmentReference(column)
	if errors.Is(err, merr.ErrServiceUnimplemented) {
		return preserve()
	}
	if err != nil {
		return nil, err
	}
	if reference == nil {
		return preserve()
	}
	element, _ := reference.Type().Element()
	literal, supported := containmentLiteral(node, element)
	if !supported {
		return preserve()
	}
	assertions.True(expectedType == nil || semantics.BoolType.EqualIgnoringOuterNullability(expectedType), "expected a containment predicate result")
	call, err := t.containmentCall(name, reference, literal)
	if missingOverload(err) {
		return preserve()
	}
	return call, err
}

// Maps supported native operators to their built-in identities.
func containmentFunction(op planpb.JSONContainsExpr_JSONOp) (fu.BuiltInFunctionName, bool) {
	switch op {
	case planpb.JSONContainsExpr_Contains:
		return fu.BuiltInArrayContains, true
	case planpb.JSONContainsExpr_ContainsAny:
		return fu.BuiltInArrayContainsAny, true
	case planpb.JSONContainsExpr_ContainsAll:
		return fu.BuiltInArrayContainsAll, true
	default:
		return "", false
	}
}

// Converts candidates into a scalar or array literal while retaining template provenance.
func containmentLiteral(node *planpb.JSONContainsExpr, element *semantics.Type) (*expressions.LiteralExpression, bool) {
	if node.Op == planpb.JSONContainsExpr_Contains {
		assertions.True(len(node.Elements) == 1, "expected one scalar containment candidate")
	}
	candidateElement := containmentCandidateType(node.Elements, element)
	values := make([]*semantics.Value, len(node.Elements))
	for i, native := range node.Elements {
		value, ok := containmentCandidate(native, candidateElement)
		if !ok {
			return nil, false
		}
		values[i] = value
	}
	var value *semantics.Value
	if node.Op == planpb.JSONContainsExpr_Contains {
		value = values[0]
	} else {
		value = semantics.NewArray(semantics.NewArrayType(candidateElement, false), values)
	}
	return expressions.NewTemplateLiteralExpression(value, node.TemplateVariableName), true
}

// Resolves the field-domain handle; imported candidates must match its operand type exactly.
func (t *Translator) containmentCall(name fu.BuiltInFunctionName, reference *expressions.ReferenceExpression, literal *expressions.LiteralExpression) (expressions.Expression, error) {
	parameterType, _ := reference.Type().Element()
	if name != fu.BuiltInArrayContains {
		parameterType = reference.Type().WithNullability(false)
	}
	if !literal.Type().Equal(parameterType) {
		return nil, merr.WrapErrServiceInternalMsg("predicate translation: containment candidate %s cannot be imported into operand %s", literal.Type(), parameterType)
	}
	handle, err := t.functions.LookupBuiltInFunction(name, []*semantics.Type{reference.Type(), parameterType})
	if err != nil {
		return nil, err
	}
	return expressions.NewCallExpression(t.functions, handle, []expressions.Expression{reference, literal})
}

// Keeps homogeneous floating candidates visible so import can refuse them for integer arrays.
func containmentCandidateType(values []*planpb.GenericValue, element *semantics.Type) *semantics.Type {
	if _, integer := element.IntegerWidth(); !integer || len(values) == 0 {
		return element
	}
	for _, value := range values {
		if _, floating := value.GetVal().(*planpb.GenericValue_FloatVal); !floating {
			return element
		}
	}
	return semantics.Float64Type
}

// Resolves a whole-array operand without extending general named-call admission.
func (t *Translator) containmentReference(column *planpb.ColumnInfo) (*expressions.ReferenceExpression, error) {
	field, err := t.resolveColumn(column)
	if err != nil {
		return nil, err
	}
	if field.TypeSchema != nil || field.ElementNullable {
		return nil, nil
	}
	switch field.ElementType {
	case schemapb.DataType_Bool, schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64,
		schemapb.DataType_Float, schemapb.DataType_Double, schemapb.DataType_String, schemapb.DataType_VarChar:
	default:
		return nil, nil
	}
	element, err := referenceType(&schemapb.FieldSchema{DataType: field.ElementType, TypeParams: field.TypeParams, IndexParams: field.IndexParams}, nil)
	if err != nil {
		return nil, err
	}
	return expressions.NewReferenceExpression(column, semantics.NewArrayType(element, field.Nullable), field.Name), nil
}

// Converts only exact scalar candidates; native narrowing and unsupported values stay opaque.
func containmentCandidate(source *planpb.GenericValue, typ *semantics.Type) (*semantics.Value, bool) {
	assertions.True(source != nil && source.Val != nil && typ != nil, "expected a present candidate and contextual type")
	if len(source.ProtoReflect().GetUnknown()) != 0 {
		return nil, false
	}
	converted := source
	switch payload := source.Val.(type) {
	case *planpb.GenericValue_BoolVal:
		if typ.Kind() != schemapb.DataType_Bool {
			return nil, false
		}
	case *planpb.GenericValue_StringVal:
		if typ.Kind() != schemapb.DataType_VarChar {
			return nil, false
		}
	case *planpb.GenericValue_Int64Val:
		if _, floating := typ.FloatWidth(); floating {
			converted = &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: float64(payload.Int64Val)}}
		} else if _, integer := typ.IntegerWidth(); !integer {
			return nil, false
		}
	case *planpb.GenericValue_FloatVal:
		if math.IsNaN(payload.FloatVal) {
			return nil, false
		}
		// Native integer arrays require integer payloads, even for integral floats.
		if _, floating := typ.FloatWidth(); !floating {
			return nil, false
		}
	default:
		return nil, false
	}
	if converted != source {
		order, comparable := exprutil.CompareRangeValues(source, converted)
		assertions.True(comparable, "numeric conversion must remain comparable")
		if order != 0 {
			return nil, false
		}
	}
	literal, err := translateLiteral(converted, typ, "")
	if err != nil {
		return nil, false
	}
	return literal.(*expressions.LiteralExpression).Value(), true
}
