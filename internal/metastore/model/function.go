package model

import (
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"

	"github.com/milvus-io/milvus/pkg/v3/common"
)

type Function struct {
	Name        string
	ID          int64
	Description string

	Type schemapb.FunctionType

	InputFieldIDs   []int64
	InputFieldNames []string

	OutputFieldIDs   []int64
	OutputFieldNames []string

	Params []*commonpb.KeyValuePair
}

func (f *Function) Clone() *Function {
	if f == nil {
		return nil
	}
	return &Function{
		Name:        f.Name,
		ID:          f.ID,
		Description: f.Description,
		Type:        f.Type,

		InputFieldIDs:   slices.Clone(f.InputFieldIDs),
		InputFieldNames: slices.Clone(f.InputFieldNames),

		OutputFieldIDs:   slices.Clone(f.OutputFieldIDs),
		OutputFieldNames: slices.Clone(f.OutputFieldNames),
		Params:           common.CloneKeyValuePairs(f.Params),
	}
}

func (f *Function) Equal(other Function) bool {
	return f.Name == other.Name &&
		f.Type == other.Type &&
		f.Description == other.Description &&
		slices.Equal(f.InputFieldNames, other.InputFieldNames) &&
		slices.Equal(f.InputFieldIDs, other.InputFieldIDs) &&
		slices.Equal(f.OutputFieldNames, other.OutputFieldNames) &&
		slices.Equal(f.OutputFieldIDs, other.OutputFieldIDs) &&
		checkParamsEqual(f.Params, other.Params)
}

func CloneFunctions(functions []*Function) []*Function {
	if functions == nil {
		return nil
	}
	clone := make([]*Function, len(functions))
	for i, function := range functions {
		clone[i] = function.Clone()
	}
	return clone
}

func MarshalFunctionModel(function *Function) *schemapb.FunctionSchema {
	if function == nil {
		return nil
	}

	return &schemapb.FunctionSchema{
		Name:             function.Name,
		Id:               function.ID,
		Description:      function.Description,
		Type:             function.Type,
		InputFieldIds:    function.InputFieldIDs,
		InputFieldNames:  function.InputFieldNames,
		OutputFieldIds:   function.OutputFieldIDs,
		OutputFieldNames: function.OutputFieldNames,
		Params:           function.Params,
	}
}

func UnmarshalFunctionModel(schema *schemapb.FunctionSchema) *Function {
	if schema == nil {
		return nil
	}
	return &Function{
		Name:        schema.GetName(),
		ID:          schema.GetId(),
		Description: schema.GetDescription(),
		Type:        schema.GetType(),

		InputFieldIDs:   schema.GetInputFieldIds(),
		InputFieldNames: schema.GetInputFieldNames(),

		OutputFieldIDs:   schema.GetOutputFieldIds(),
		OutputFieldNames: schema.GetOutputFieldNames(),
		Params:           schema.GetParams(),
	}
}

func MarshalFunctionModels(functions []*Function) []*schemapb.FunctionSchema {
	if functions == nil {
		return nil
	}

	functionSchemas := make([]*schemapb.FunctionSchema, len(functions))
	for idx, function := range functions {
		functionSchemas[idx] = MarshalFunctionModel(function)
	}
	return functionSchemas
}

func UnmarshalFunctionModels(functions []*schemapb.FunctionSchema) []*Function {
	if functions == nil {
		return nil
	}

	functionSchemas := make([]*Function, len(functions))
	for idx, function := range functions {
		functionSchemas[idx] = UnmarshalFunctionModel(function)
	}
	return functionSchemas
}
