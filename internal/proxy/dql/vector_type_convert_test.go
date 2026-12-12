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
	"math"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestNormalizeFp32ToFp16Bf16VectorFieldData(t *testing.T) {
	newTestSchema := func(dataType schemapb.DataType) *schemaInfo {
		return mustNewSchemaInfo(&schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  100,
					Name:     "vector",
					DataType: dataType,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "2"},
					},
				},
			},
		})
	}

	for _, tt := range []struct {
		name      string
		dataType  schemapb.DataType
		fieldData *schemapb.FieldData
		wantBytes func([]float32) []byte
	}{
		{
			name:      "float16",
			dataType:  schemapb.DataType_Float16Vector,
			fieldData: testFloatVectorFieldData("vector", []float32{0.1, 0.2, 0.3, 0.4}, 2),
			wantBytes: typeutil.Float32ArrayToFloat16Bytes,
		},
		{
			name:      "bfloat16",
			dataType:  schemapb.DataType_BFloat16Vector,
			fieldData: testFloatVectorFieldData("vector", []float32{0.1, 0.2, 0.3, 0.4}, 2),
			wantBytes: typeutil.Float32ArrayToBFloat16Bytes,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			floatData := append([]float32(nil), tt.fieldData.GetVectors().GetFloatVector().GetData()...)
			schema := newTestSchema(tt.dataType)
			err := FillFieldPropertiesOnly([]*schemapb.FieldData{tt.fieldData}, schema)
			assert.NoError(t, err)

			err = NormalizeFP32ToFP16BF16VectorFieldData([]*schemapb.FieldData{tt.fieldData}, schema)
			assert.NoError(t, err)
			assert.Equal(t, tt.dataType, tt.fieldData.GetType())
			assert.Equal(t, int64(2), tt.fieldData.GetVectors().GetDim())
			if tt.dataType == schemapb.DataType_Float16Vector {
				assert.Equal(t, tt.wantBytes(floatData), tt.fieldData.GetVectors().GetFloat16Vector())
			} else {
				assert.Equal(t, tt.wantBytes(floatData), tt.fieldData.GetVectors().GetBfloat16Vector())
			}
		})
	}

	t.Run("skip non fp16 bf16 schema field", func(t *testing.T) {
		fieldData := testFloatVectorFieldData("vector", []float32{0.1, 0.2}, 2)
		schema := newTestSchema(schemapb.DataType_FloatVector)
		err := FillFieldPropertiesOnly([]*schemapb.FieldData{fieldData}, schema)
		assert.NoError(t, err)
		err = NormalizeFP32ToFP16BF16VectorFieldData([]*schemapb.FieldData{fieldData}, schema)
		assert.NoError(t, err)
		assert.NotNil(t, fieldData.GetVectors().GetFloatVector())
	})

	t.Run("skip non float vector payload", func(t *testing.T) {
		fieldData := &schemapb.FieldData{FieldName: "vector"}
		schema := newTestSchema(schemapb.DataType_Float16Vector)
		err := NormalizeFP32ToFP16BF16VectorFieldData([]*schemapb.FieldData{fieldData}, schema)
		assert.NoError(t, err)
	})

	t.Run("unknown field", func(t *testing.T) {
		fieldData := testFloatVectorFieldData("missing", []float32{0.1, 0.2}, 2)
		err := NormalizeFP32ToFP16BF16VectorFieldData([]*schemapb.FieldData{fieldData}, newTestSchema(schemapb.DataType_Float16Vector))
		assert.Error(t, err)
	})

	t.Run("invalid fp32 value", func(t *testing.T) {
		fieldData := testFloatVectorFieldData("vector", []float32{float32(math.Inf(1)), 0.2}, 2)
		schema := newTestSchema(schemapb.DataType_Float16Vector)
		err := FillFieldPropertiesOnly([]*schemapb.FieldData{fieldData}, schema)
		assert.NoError(t, err)
		err = NormalizeFP32ToFP16BF16VectorFieldData([]*schemapb.FieldData{fieldData}, schema)
		assert.Error(t, err)
	})
}

func testFloatVectorFieldData(fieldName string, data []float32, dim int64) *schemapb.FieldData {
	return &schemapb.FieldData{
		FieldName: fieldName,
		Type:      schemapb.DataType_FloatVector,
		Field: &schemapb.FieldData_Vectors{
			Vectors: &schemapb.VectorField{
				Dim: dim,
				Data: &schemapb.VectorField_FloatVector{
					FloatVector: &schemapb.FloatArray{Data: data},
				},
			},
		},
	}
}

func mustNewSchemaInfo(schema *schemapb.CollectionSchema) *schemaInfo {
	si, err := metacache.NewSchemaInfo(schema)
	if err != nil {
		panic(err)
	}
	return si
}
