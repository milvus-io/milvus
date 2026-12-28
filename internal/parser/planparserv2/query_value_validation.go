package planparserv2

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func queryValueHasNonFiniteFloat(value *planpb.GenericValue) bool {
	switch v := value.GetVal().(type) {
	case *planpb.GenericValue_FloatVal:
		return math.IsNaN(v.FloatVal) || math.IsInf(v.FloatVal, 0)
	case *planpb.GenericValue_ArrayVal:
		for _, element := range v.ArrayVal.GetArray() {
			if queryValueHasNonFiniteFloat(element) {
				return true
			}
		}
	}
	return false
}

func validateIntegerArrayQueryValues(column *planpb.ColumnInfo, values []*planpb.GenericValue) error {
	if column.GetDataType() != schemapb.DataType_Array || !typeutil.IsIntegerType(column.GetElementType()) {
		return nil
	}
	for _, value := range values {
		if queryValueHasNonFiniteFloat(value) {
			return merr.WrapErrQueryPlanMsg("non-finite floating-point query values cannot be cast to integer array element type %s", column.GetElementType().String())
		}
	}
	return nil
}

// Validate whole-array values at the point of conversion. A parent AND/OR
// may discard one operand before a later walk of the predicate could see it.
// Subscripts and scalar struct elements already cast to their leaf type.
func castColumnValue(dataType schemapb.DataType, column *planpb.ColumnInfo, value *planpb.GenericValue) (*planpb.GenericValue, error) {
	if dataType == schemapb.DataType_Array {
		elements := value.GetArrayVal().GetArray()
		// IN becomes a disjunction of array equalities. A whole nested
		// array can only match [] via the array_length == 0 rewrite.
		if column.GetElementType() == schemapb.DataType_Array && len(elements) > 0 {
			return nil, merr.WrapErrQueryPlanMsg("a nested array field can only be compared with an empty array in an IN list")
		}
		if err := validateIntegerArrayQueryValues(column, elements); err != nil {
			return nil, err
		}
	}
	return castValue(dataType, value)
}
