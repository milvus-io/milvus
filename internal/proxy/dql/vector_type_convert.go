// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dql

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func NormalizeFP32ToFP16BF16VectorFieldData(columns []*schemapb.FieldData, schema *schemaInfo) error {
	for _, fieldData := range columns {
		fieldSchema, err := schema.SchemaHelper.GetFieldFromNameDefaultJSON(fieldData.GetFieldName())
		if err != nil {
			return err
		}
		if err := normalizeFP32ToFP16BF16VectorField(fieldData, fieldSchema); err != nil {
			return err
		}
	}
	return nil
}

func normalizeFP32ToFP16BF16VectorField(fieldData *schemapb.FieldData, fieldSchema *schemapb.FieldSchema) error {
	fieldType := fieldSchema.GetDataType()
	if fieldType != schemapb.DataType_Float16Vector && fieldType != schemapb.DataType_BFloat16Vector {
		return nil
	}
	vectors := fieldData.GetVectors()
	if vectors == nil || vectors.GetFloatVector() == nil {
		return nil
	}
	converted, err := typeutil.ConvertFloat32ToFP16BF16Bytes(vectors.GetFloatVector().GetData(), fieldType)
	if err != nil {
		return err
	}
	switch fieldType {
	case schemapb.DataType_Float16Vector:
		vectors.Data = &schemapb.VectorField_Float16Vector{Float16Vector: converted}
	case schemapb.DataType_BFloat16Vector:
		vectors.Data = &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: converted}
	}
	return nil
}
