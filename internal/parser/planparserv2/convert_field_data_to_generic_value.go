package planparserv2

import (
	"bytes"
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func convertArrayValue(templateName string, templateValue *schemapb.TemplateArrayValue) (*planpb.GenericValue, error) {
	var arrayValues []*planpb.GenericValue
	var elementType schemapb.DataType
	// An empty SDK list has no element from which to infer a concrete oneof
	// type. Preserve it as an untyped empty array; consumers with field context
	// can still interpret its semantics (for example, ARRAY == []).
	if templateValue != nil && templateValue.GetData() == nil {
		return &planpb.GenericValue{
			Val: &planpb.GenericValue_ArrayVal{
				ArrayVal: &planpb.Array{
					SameType:    true,
					ElementType: schemapb.DataType_None,
				},
			},
		}, nil
	}
	switch templateValue.GetData().(type) {
	case *schemapb.TemplateArrayValue_BoolData:
		elements := templateValue.GetBoolData().GetData()
		arrayValues = make([]*planpb.GenericValue, len(elements))
		for i, element := range elements {
			arrayValues[i] = &planpb.GenericValue{
				Val: &planpb.GenericValue_BoolVal{
					BoolVal: element,
				},
			}
		}
		elementType = schemapb.DataType_Bool
	case *schemapb.TemplateArrayValue_LongData:
		elements := templateValue.GetLongData().GetData()
		arrayValues = make([]*planpb.GenericValue, len(elements))
		for i, element := range elements {
			arrayValues[i] = &planpb.GenericValue{
				Val: &planpb.GenericValue_Int64Val{
					Int64Val: element,
				},
			}
		}
		elementType = schemapb.DataType_Int64
	case *schemapb.TemplateArrayValue_DoubleData:
		elements := templateValue.GetDoubleData().GetData()
		arrayValues = make([]*planpb.GenericValue, len(elements))
		for i, element := range elements {
			if math.IsNaN(element) {
				return nil, nanInFilterExprError()
			}
			arrayValues[i] = &planpb.GenericValue{
				Val: &planpb.GenericValue_FloatVal{
					FloatVal: element,
				},
			}
		}
		elementType = schemapb.DataType_Double
	case *schemapb.TemplateArrayValue_StringData:
		elements := templateValue.GetStringData().GetData()
		arrayValues = make([]*planpb.GenericValue, len(elements))
		for i, element := range elements {
			arrayValues[i] = &planpb.GenericValue{
				Val: &planpb.GenericValue_StringVal{
					StringVal: element,
				},
			}
		}
		elementType = schemapb.DataType_VarChar
	case *schemapb.TemplateArrayValue_ArrayData:
		elements := templateValue.GetArrayData().GetData()
		arrayValues = make([]*planpb.GenericValue, len(elements))
		for i, element := range elements {
			targetValue, err := convertArrayValue(templateName, element)
			if err != nil {
				return nil, err
			}
			arrayValues[i] = targetValue
		}
		elementType = schemapb.DataType_Array
	case *schemapb.TemplateArrayValue_JsonData:
		elements := templateValue.GetJsonData().GetData()
		arrayValues = make([]*planpb.GenericValue, len(elements))
		for i, element := range elements {
			var jsonElement interface{}
			err := json.Unmarshal(element, &jsonElement)
			if err != nil {
				return nil, err
			}
			decoder := json.NewDecoder(bytes.NewBuffer(element))
			decoder.UseNumber()
			var value interface{}
			if err = decoder.Decode(&value); err != nil {
				return nil, err
			}
			parsedValue, _, err := parseJSONValue(value)
			if err != nil {
				return nil, err
			}
			arrayValues[i] = parsedValue
		}
		elementType = schemapb.DataType_JSON
	default:
		return nil, merr.WrapErrQueryPlanMsg("unknown template variable value type")
	}
	return &planpb.GenericValue{
		Val: &planpb.GenericValue_ArrayVal{
			ArrayVal: &planpb.Array{
				Array:       arrayValues,
				SameType:    elementType != schemapb.DataType_JSON,
				ElementType: elementType,
			},
		},
	}, nil
}

func ConvertToGenericValue(templateName string, templateValue *schemapb.TemplateValue) (*planpb.GenericValue, error) {
	if templateValue == nil {
		return nil, merr.WrapErrQueryPlanMsg("expression template variable value is nil, template name: {%s}", templateName)
	}
	switch templateValue.GetVal().(type) {
	case *schemapb.TemplateValue_BoolVal:
		return &planpb.GenericValue{
			Val: &planpb.GenericValue_BoolVal{
				BoolVal: templateValue.GetBoolVal(),
			},
		}, nil
	case *schemapb.TemplateValue_Int64Val:
		return &planpb.GenericValue{
			Val: &planpb.GenericValue_Int64Val{
				Int64Val: templateValue.GetInt64Val(),
			},
		}, nil
	case *schemapb.TemplateValue_FloatVal:
		if math.IsNaN(templateValue.GetFloatVal()) {
			return nil, nanInFilterExprError()
		}
		return &planpb.GenericValue{
			Val: &planpb.GenericValue_FloatVal{
				FloatVal: templateValue.GetFloatVal(),
			},
		}, nil
	case *schemapb.TemplateValue_StringVal:
		return &planpb.GenericValue{
			Val: &planpb.GenericValue_StringVal{
				StringVal: templateValue.GetStringVal(),
			},
		}, nil
	case *schemapb.TemplateValue_ArrayVal:
		return convertArrayValue(templateName, templateValue.GetArrayVal())
	case *schemapb.TemplateValue_BytesVal:
		// Raw binary payload (e.g. a client pre-built membership-filter blob).
		return &planpb.GenericValue{
			Val: &planpb.GenericValue_BytesVal{
				BytesVal: templateValue.GetBytesVal(),
			},
		}, nil
	default:
		return nil, merr.WrapErrQueryPlanMsg("expression elements can only be scalars")
	}
}

func UnmarshalExpressionValues(input map[string]*schemapb.TemplateValue) (map[string]*planpb.GenericValue, error) {
	result := make(map[string]*planpb.GenericValue, len(input))
	for name, value := range input {
		rv, err := ConvertToGenericValue(name, value)
		if err != nil {
			return nil, err
		}
		result[name] = rv
	}
	return result, nil
}
