package agg

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ProjectionType describes one input to the aggregate, independently of its
// storage type. A regular ARRAY is never implicitly expanded.
func ProjectionType(field *schemapb.FieldSchema) schemapb.DataType {
	if field.GetDataType() == schemapb.DataType_Array && typeutil.IsStructSubField(field.GetName()) {
		return field.GetElementType()
	}
	return field.GetDataType()
}

func isSupportedAggFieldType(aggregateName string, dt schemapb.DataType) bool {
	switch aggregateName {
	case kCount:
		// count(*) uses DataType_None; count(field) can work for any type since it
		// doesn't depend on the field's scalar representation in reducer.
		return true
	case kSum, kAvg, kVarPop, kVarSamp, kStddevPop, kStddevSamp:
		switch dt {
		case schemapb.DataType_Int8,
			schemapb.DataType_Int16,
			schemapb.DataType_Int32,
			schemapb.DataType_Int64,
			schemapb.DataType_Float,
			schemapb.DataType_Double:
			return true
		default:
			return false
		}
	case kMin, kMax:
		switch dt {
		case schemapb.DataType_Int8,
			schemapb.DataType_Int16,
			schemapb.DataType_Int32,
			schemapb.DataType_Int64,
			schemapb.DataType_Float,
			schemapb.DataType_Double,
			schemapb.DataType_VarChar,
			schemapb.DataType_String,
			schemapb.DataType_Timestamptz:
			return true
		default:
			return false
		}
	default:
		// operator validity is handled by NewAggregate; keep this conservative.
		return false
	}
}

// ValidateAggFieldType checks whether the input field type can be used by the
// given aggregation operator.
//
// Note: operator name is expected to be normalized (lowercase) by caller.
func ValidateAggFieldType(aggregateName string, dt schemapb.DataType) error {
	if !isSupportedAggFieldType(aggregateName, dt) {
		return merr.WrapErrParameterInvalidMsg("aggregation operator %s does not support data type %s", aggregateName, dt.String())
	}
	return nil
}

// ValidateElementScope keeps grouping keys from the parent row available,
// but never repeats parent measures or zips unrelated StructArrays.
func ValidateElementScope(schema *schemapb.CollectionSchema, query *planpb.QueryPlanNode) error {
	if len(schema.GetStructArrayFields()) == 0 || (len(query.GetGroupByFieldIds()) == 0 && len(query.GetAggregates()) == 0) {
		return nil
	}
	// Retain the schema entry as well as its owner. A projection can
	// reference the same child in several aggregates.
	type childField struct {
		parent string
		field  *schemapb.FieldSchema
	}
	children := make(map[int64]childField)
	for _, parent := range schema.GetStructArrayFields() {
		for _, field := range parent.GetFields() {
			children[field.GetFieldID()] = childField{parent.GetName(), field}
		}
	}
	filter := query.GetPredicates().GetElementFilterExpr().GetStructName()
	scope := filter
	hasChild, star := false, false
	var parentMeasure int64
	bind := func(id int64) error {
		child, ok := children[id]
		if !ok {
			return nil
		}
		if scope != "" && scope != child.parent {
			return merr.WrapErrParameterInvalidMsg("cannot aggregate elements from both %s and %s", scope, child.parent)
		}
		field := child.field
		if field.GetDataType() != schemapb.DataType_Array || ProjectionType(field) == schemapb.DataType_Array || field.GetElementType() == schemapb.DataType_None {
			return merr.WrapErrParameterInvalidMsg("aggregation requires a scalar child, got %s", field.GetName())
		}
		scope = child.parent
		hasChild = true
		return nil
	}
	for _, id := range query.GetGroupByFieldIds() {
		if err := bind(id); err != nil {
			return err
		}
	}
	childKey := hasChild
	for _, op := range query.GetAggregates() {
		id := op.GetFieldId()
		switch {
		case id == 0:
			star = true
		case children[id].field == nil:
			parentMeasure = id
		default:
			if err := bind(id); err != nil {
				return err
			}
		}
	}
	if !hasChild {
		return nil
	}
	if parentMeasure != 0 {
		return merr.WrapErrParameterInvalidMsg("cannot aggregate parent field %s together with elements of %s", typeutil.GetFieldByID(schema, parentMeasure).GetName(), scope)
	}
	if star && !childKey && filter == "" {
		return merr.WrapErrParameterInvalidMsg("count(*) with a child aggregate requires an element filter or a child grouping key")
	}
	return nil
}
