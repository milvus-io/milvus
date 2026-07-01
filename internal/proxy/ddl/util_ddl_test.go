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

package ddl

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func testArrayTypeSchema(element *schemapb.TypeSchema, params ...*commonpb.KeyValuePair) *schemapb.TypeSchema {
	return &schemapb.TypeSchema{
		Kind:       &schemapb.TypeSchema_ArrayElement{ArrayElement: element},
		TypeParams: params,
	}
}

func TestValidateFieldName(t *testing.T) {
	assert.Nil(t, validateFieldName("abc"))
	assert.Nil(t, validateFieldName("_123abc"))
	assert.Nil(t, validateFieldName("abc123_"))

	longName := make([]byte, 256)
	for i := 0; i < len(longName); i++ {
		longName[i] = 'a'
	}
	invalidNames := []string{
		"123abc",
		"$abc",
		"abc$",
		"_12 ac",
		" ",
		"",
		string(longName),
		"中文",
		"True",
		"null",
		"Null",
		"NULL",
		"nUlL",
		"NuLL",
		"array_contains",
		"json_contains_any",
		"ARRAY_LENGTH",
	}

	for _, name := range invalidNames {
		assert.NotNil(t, validateFieldName(name))
	}
}

func TestValidateDimension(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value string
		cause error
	}{
		{name: "malformed", value: "abc", cause: strconv.ErrSyntax},
		{name: "overflow", value: "9223372036854775808", cause: strconv.ErrRange},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateDimension(&schemapb.FieldSchema{
				Name:     "embedding",
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: tc.value},
				},
			})
			assertParameterParseError(t, err, tc.cause, tc.value, "embedding", common.DimKey)
		})
	}

	fieldSchema := &schemapb.FieldSchema{
		DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "1",
			},
		},
	}
	assert.NotNil(t, validateDimension(fieldSchema))
	fieldSchema = &schemapb.FieldSchema{
		DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "2",
			},
		},
	}
	assert.Nil(t, validateDimension(fieldSchema))
	fieldSchema.TypeParams = []*commonpb.KeyValuePair{
		{
			Key:   common.DimKey,
			Value: paramtable.Get().ProxyCfg.MaxDimension.GetValue(),
		},
	}
	assert.Nil(t, validateDimension(fieldSchema))

	// invalid dim
	fieldSchema.TypeParams = []*commonpb.KeyValuePair{
		{
			Key:   common.DimKey,
			Value: "-1",
		},
	}
	assert.NotNil(t, validateDimension(fieldSchema))
	fieldSchema.TypeParams = []*commonpb.KeyValuePair{
		{
			Key:   common.DimKey,
			Value: strconv.Itoa(int(paramtable.Get().ProxyCfg.MaxDimension.GetAsInt32() + 1)),
		},
	}
	assert.NotNil(t, validateDimension(fieldSchema))

	fieldSchema.DataType = schemapb.DataType_BinaryVector
	fieldSchema.TypeParams = []*commonpb.KeyValuePair{
		{
			Key:   common.DimKey,
			Value: "8",
		},
	}
	assert.Nil(t, validateDimension(fieldSchema))
	fieldSchema.TypeParams = []*commonpb.KeyValuePair{
		{
			Key:   common.DimKey,
			Value: strconv.Itoa(paramtable.Get().ProxyCfg.MaxDimension.GetAsInt()),
		},
	}
	assert.Nil(t, validateDimension(fieldSchema))
	fieldSchema.TypeParams = []*commonpb.KeyValuePair{
		{
			Key:   common.DimKey,
			Value: "9",
		},
	}
	assert.NotNil(t, validateDimension(fieldSchema))

	fieldSchema.TypeParams = []*commonpb.KeyValuePair{
		{
			Key:   common.DimKey,
			Value: "262145",
		},
	}
	assert.NotNil(t, validateDimension(fieldSchema))

	fieldSchema.DataType = schemapb.DataType_Int8Vector
	fieldSchema.TypeParams = []*commonpb.KeyValuePair{
		{
			Key:   common.DimKey,
			Value: "200",
		},
	}
	assert.Nil(t, validateDimension(fieldSchema))

	fieldSchema.TypeParams = []*commonpb.KeyValuePair{
		{
			Key:   common.DimKey,
			Value: "201",
		},
	}
	assert.Nil(t, validateDimension(fieldSchema))

	fieldSchema.TypeParams = []*commonpb.KeyValuePair{
		{
			Key:   common.DimKey,
			Value: strconv.Itoa(int(paramtable.Get().ProxyCfg.MaxDimension.GetAsInt32() + 1)),
		},
	}
	assert.NotNil(t, validateDimension(fieldSchema))
}

func TestValidateLoadFieldsListInvalidSkipLoad(t *testing.T) {
	for _, inStruct := range []bool{false, true} {
		t.Run(fmt.Sprintf("struct=%t", inStruct), func(t *testing.T) {
			field := &schemapb.FieldSchema{
				Name: "payload",
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.FieldSkipLoadKey, Value: "invalid_bool"},
				},
			}
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
			if inStruct {
				schema.Fields = nil
				schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{
					{Name: "items", Fields: []*schemapb.FieldSchema{field}},
				}
			}

			require.NoError(t, transformStructFieldNames(schema))
			err := validateLoadFieldsList(schema)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			assert.ErrorIs(t, err, strconv.ErrSyntax)
			var parseErr *strconv.NumError
			require.ErrorAs(t, err, &parseErr)
			assert.Equal(t, "invalid_bool", parseErr.Num)
			status := merr.Status(err)
			assert.Equal(t, int32(1100), status.GetCode())
			assert.Equal(t, "true", status.GetExtraInfo()[merr.InputErrorFlagKey])
			assert.False(t, status.GetRetriable())
			assert.Contains(t, status.GetReason(), common.FieldSkipLoadKey)
			assert.Contains(t, status.GetReason(), field.GetName())
			assert.Contains(t, status.GetReason(), parseErr.Error())
			assert.Contains(t, status.GetReason(), fmt.Sprintf("of field %s must be a boolean", field.GetName()))
		})
	}
}

func TestValidateLoadFieldsList(t *testing.T) {
	type testCase struct {
		tag       string
		schema    *schemapb.CollectionSchema
		expectErr bool
	}

	rowIDField := &schemapb.FieldSchema{
		FieldID:  common.RowIDField,
		Name:     common.RowIDFieldName,
		DataType: schemapb.DataType_Int64,
	}
	timestampField := &schemapb.FieldSchema{
		FieldID:  common.TimeStampField,
		Name:     common.TimeStampFieldName,
		DataType: schemapb.DataType_Int64,
	}
	pkField := &schemapb.FieldSchema{
		FieldID:      common.StartOfUserFieldID,
		Name:         "pk",
		DataType:     schemapb.DataType_Int64,
		IsPrimaryKey: true,
	}
	scalarField := &schemapb.FieldSchema{
		FieldID:  common.StartOfUserFieldID + 1,
		Name:     "text",
		DataType: schemapb.DataType_VarChar,
	}
	partitionKeyField := &schemapb.FieldSchema{
		FieldID:        common.StartOfUserFieldID + 2,
		Name:           "part_key",
		DataType:       schemapb.DataType_Int64,
		IsPartitionKey: true,
	}
	vectorField := &schemapb.FieldSchema{
		FieldID:  common.StartOfUserFieldID + 3,
		Name:     "vector",
		DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "768"},
		},
	}
	dynamicField := &schemapb.FieldSchema{
		FieldID:   common.StartOfUserFieldID + 4,
		Name:      common.MetaFieldName,
		DataType:  schemapb.DataType_JSON,
		IsDynamic: true,
	}
	clusteringKeyField := &schemapb.FieldSchema{
		FieldID:         common.StartOfUserFieldID + 5,
		Name:            common.MetaFieldName,
		DataType:        schemapb.DataType_Int32,
		IsClusteringKey: true,
	}

	addSkipLoadAttr := func(f *schemapb.FieldSchema, flag bool) *schemapb.FieldSchema {
		result := typeutil.Clone(f)
		result.TypeParams = append(f.TypeParams, &commonpb.KeyValuePair{
			Key:   common.FieldSkipLoadKey,
			Value: strconv.FormatBool(flag),
		})
		return result
	}

	testCases := []testCase{
		{
			tag: "default",
			schema: &schemapb.CollectionSchema{
				EnableDynamicField: true,
				Fields: []*schemapb.FieldSchema{
					rowIDField,
					timestampField,
					pkField,
					scalarField,
					partitionKeyField,
					vectorField,
					dynamicField,
					clusteringKeyField,
				},
			},
			expectErr: false,
		},
		{
			tag: "pk_not_loaded",
			schema: &schemapb.CollectionSchema{
				EnableDynamicField: true,
				Fields: []*schemapb.FieldSchema{
					rowIDField,
					timestampField,
					addSkipLoadAttr(pkField, true),
					scalarField,
					partitionKeyField,
					vectorField,
					dynamicField,
				},
			},
			expectErr: true,
		},
		{
			tag: "part_key_not_loaded",
			schema: &schemapb.CollectionSchema{
				EnableDynamicField: true,
				Fields: []*schemapb.FieldSchema{
					rowIDField,
					timestampField,
					pkField,
					scalarField,
					addSkipLoadAttr(partitionKeyField, true),
					vectorField,
					dynamicField,
				},
			},
			expectErr: true,
		},
		{
			tag: "vector_not_loaded",
			schema: &schemapb.CollectionSchema{
				EnableDynamicField: true,
				Fields: []*schemapb.FieldSchema{
					rowIDField,
					timestampField,
					pkField,
					scalarField,
					partitionKeyField,
					addSkipLoadAttr(vectorField, true),
					dynamicField,
				},
			},
			expectErr: true,
		},
		{
			tag: "clustering_key_not_loaded",
			schema: &schemapb.CollectionSchema{
				EnableDynamicField: true,
				Fields: []*schemapb.FieldSchema{
					rowIDField,
					timestampField,
					pkField,
					scalarField,
					partitionKeyField,
					vectorField,
					dynamicField,
					addSkipLoadAttr(clusteringKeyField, true),
				},
			},
			expectErr: true,
		},
		{
			tag: "no_vector_field_schema",
			schema: &schemapb.CollectionSchema{
				EnableDynamicField: true,
				Fields: []*schemapb.FieldSchema{
					rowIDField,
					timestampField,
					pkField,
					scalarField,
					partitionKeyField,
					dynamicField,
				},
			},
			expectErr: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.tag, func(t *testing.T) {
			err := validateLoadFieldsList(tc.schema)
			if tc.expectErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidateFieldAllowsAnalyzerParamsWithoutEnableAnalyzer(t *testing.T) {
	field := &schemapb.FieldSchema{
		Name:     "text_field",
		DataType: schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "100"},
			{Key: common.AnalyzerParamKey, Value: `{"tokenizer":"standard"}`},
		},
	}
	schema := &schemapb.CollectionSchema{Name: "test_collection"}

	err := ValidateField(field, schema)
	require.NoError(t, err)
}

func TestValidateFieldNestedArray(t *testing.T) {
	schema := &schemapb.CollectionSchema{Name: "test_collection"}
	nestedField := func(element *schemapb.TypeSchema) *schemapb.FieldSchema {
		rootParams := []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}}
		return &schemapb.FieldSchema{
			Name:        "nested_array",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Array,
			TypeParams:  rootParams,
			TypeSchema:  testArrayTypeSchema(element, rootParams...),
		}
	}
	leafType := func(dataType schemapb.DataType, params ...*commonpb.KeyValuePair) *schemapb.TypeSchema {
		return &schemapb.TypeSchema{
			Kind:       &schemapb.TypeSchema_LeafType{LeafType: dataType},
			TypeParams: params,
		}
	}

	t.Run("top-level nested array rejected", func(t *testing.T) {
		field := nestedField(testArrayTypeSchema(
			leafType(schemapb.DataType_Int64),
			&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "10"},
		))
		err := ValidateField(field, schema)
		require.ErrorContains(t, err, "nested array can only be in a struct array field")
	})

	t.Run("array of array in struct field supported", func(t *testing.T) {
		field := nestedField(testArrayTypeSchema(
			leafType(schemapb.DataType_Int64),
			&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "10"},
		))
		assert.NoError(t, ValidateFieldsInStruct(field, schema))
	})

	t.Run("root capacity mirror is optional", func(t *testing.T) {
		field := nestedField(testArrayTypeSchema(
			leafType(schemapb.DataType_Int64),
			&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "10"},
		))
		field.TypeParams = nil
		assert.NoError(t, ValidateFieldsInStruct(field, schema))
	})

	t.Run("root capacity mirror must match", func(t *testing.T) {
		field := nestedField(testArrayTypeSchema(
			leafType(schemapb.DataType_Int64),
			&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "10"},
		))
		field.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "50"}}
		err := ValidateFieldsInStruct(field, schema)
		require.ErrorContains(t, err, "must match type_schema root capacity")
	})

	t.Run("root type schema capacity is required", func(t *testing.T) {
		field := nestedField(testArrayTypeSchema(
			leafType(schemapb.DataType_Int64),
			&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "10"},
		))
		field.TypeSchema.TypeParams = nil
		err := ValidateFieldsInStruct(field, schema)
		require.ErrorContains(t, err, "type param(max_capacity) should be specified")
	})

	t.Run("nested type schema capacity is required", func(t *testing.T) {
		field := nestedField(testArrayTypeSchema(
			leafType(schemapb.DataType_Int64),
			&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "10"},
		))
		field.TypeSchema.GetArrayElement().TypeParams = nil
		err := ValidateFieldsInStruct(field, schema)
		require.ErrorContains(t, err, "type param(max_capacity) should be specified")
	})

	t.Run("root type schema capacity observes configured limit", func(t *testing.T) {
		field := nestedField(testArrayTypeSchema(
			leafType(schemapb.DataType_Int64),
			&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "10"},
		))
		field.TypeParams = nil
		field.TypeSchema.TypeParams[0].Value = strconv.FormatInt(
			paramtable.Get().ProxyCfg.MaxArrayCapacity.GetAsInt64()+1, 10)
		err := ValidateFieldsInStruct(field, schema)
		require.ErrorContains(t, err, "maximum capacity")
	})

	t.Run("nested type schema capacity observes configured limit", func(t *testing.T) {
		field := nestedField(testArrayTypeSchema(
			leafType(schemapb.DataType_Int64),
			&commonpb.KeyValuePair{
				Key: common.MaxCapacityKey,
				Value: strconv.FormatInt(
					paramtable.Get().ProxyCfg.MaxArrayCapacity.GetAsInt64()+1, 10),
			},
		))
		err := ValidateFieldsInStruct(field, schema)
		require.ErrorContains(t, err, "maximum capacity")
	})

	t.Run("valid array of varchar array", func(t *testing.T) {
		field := nestedField(testArrayTypeSchema(
			leafType(schemapb.DataType_VarChar,
				&commonpb.KeyValuePair{Key: common.MaxLengthKey, Value: "64"}),
			&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "10"},
		))
		assert.NoError(t, ValidateFieldsInStruct(field, schema))
	})

	t.Run("nested varchar array missing max length", func(t *testing.T) {
		field := nestedField(testArrayTypeSchema(
			leafType(schemapb.DataType_VarChar),
			&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "10"},
		))
		err := ValidateFieldsInStruct(field, schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "max_length")
	})

	t.Run("missing type schema", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:        "nested_array",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Array,
			TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
		}
		err := ValidateFieldsInStruct(field, schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "element type Array is not supported")
		assert.Contains(t, err.Error(), "must specify type_schema")
	})

	t.Run("type schema element type mismatch", func(t *testing.T) {
		field := nestedField(testArrayTypeSchema(
			leafType(schemapb.DataType_Int64),
			&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "10"},
		))
		field.ElementType = schemapb.DataType_Int64
		err := ValidateFieldsInStruct(field, schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "must specify data_type Array and element_type Array")
	})

	t.Run("deeper nested array rejected", func(t *testing.T) {
		field := nestedField(testArrayTypeSchema(
			testArrayTypeSchema(
				leafType(schemapb.DataType_Int64),
				&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "5"},
			),
			&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "10"},
		))
		err := ValidateFieldsInStruct(field, schema)
		require.ErrorContains(t, err, "supports exactly one nested array level")
	})

	t.Run("nested array in struct array field supported", func(t *testing.T) {
		field := nestedField(testArrayTypeSchema(
			leafType(schemapb.DataType_Int64),
			&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "10"},
		))
		require.NoError(t, ValidateStructArrayField(
			&schemapb.StructArrayFieldSchema{
				Name:   "struct_array",
				Fields: []*schemapb.FieldSchema{field},
			},
			schema,
		))
	})
}

func TestValidateFieldNestedArrayOfVector(t *testing.T) {
	schema := &schemapb.CollectionSchema{Name: "test_collection"}

	nestedField := func() *schemapb.FieldSchema {
		return &schemapb.FieldSchema{
			Name:        "nested_array_of_vector",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Array,
			TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
			TypeSchema: &schemapb.TypeSchema{
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
				Kind: &schemapb.TypeSchema_ArrayElement{
					ArrayElement: &schemapb.TypeSchema{
						TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "10"}},
						Kind: &schemapb.TypeSchema_ArrayElement{
							ArrayElement: &schemapb.TypeSchema{
								Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_ArrayOfVector},
							},
						},
					},
				},
			},
		}
	}

	t.Run("top-level nested array of vector rejected", func(t *testing.T) {
		err := ValidateField(nestedField(), schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "element type ArrayOfVector is not supported")
	})

	t.Run("plain struct field array of vector still supported", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:        "array_of_vector",
			DataType:    schemapb.DataType_ArrayOfVector,
			ElementType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxCapacityKey, Value: "100"},
				{Key: common.DimKey, Value: "4"},
			},
		}
		assert.NoError(t, ValidateFieldsInStruct(field, schema))
	})

	t.Run("plain top-level array of vector still rejected", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:        "array_of_vector",
			DataType:    schemapb.DataType_ArrayOfVector,
			ElementType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxCapacityKey, Value: "100"},
				{Key: common.DimKey, Value: "4"},
			},
		}
		err := ValidateField(field, schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "array of vector can only be in the struct array field")
	})

	t.Run("old-style nested array of vector rejected", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:        "nested_array_of_vector",
			DataType:    schemapb.DataType_ArrayOfVector,
			TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
			ElementType: schemapb.DataType_ArrayOfVector,
		}
		err := ValidateFieldsInStruct(field, schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "nested ArrayOfVector is not supported")
	})
}

func Test_validateMaxCapacityPerRow(t *testing.T) {
	paramtable.Init()

	t.Run("normal case", func(t *testing.T) {
		arrayField := &schemapb.FieldSchema{
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{
				{
					Key:   common.MaxLengthKey,
					Value: "100",
				},
				{
					Key:   common.MaxCapacityKey,
					Value: "10",
				},
			},
		}

		err := validateMaxCapacityPerRow("collection", arrayField)
		assert.NoError(t, err)
	})

	t.Run("no max capacity", func(t *testing.T) {
		arrayField := &schemapb.FieldSchema{
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Int64,
		}

		err := validateMaxCapacityPerRow("collection", arrayField)
		assert.Error(t, err)
	})

	for _, tc := range []struct {
		name  string
		value string
		cause error
	}{
		{name: "max capacity not int", value: "six", cause: strconv.ErrSyntax},
		{name: "max capacity overflows int64", value: "9223372036854775808", cause: strconv.ErrRange},
	} {
		t.Run(tc.name, func(t *testing.T) {
			arrayField := &schemapb.FieldSchema{
				Name:        "arr",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_Int64,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxCapacityKey, Value: tc.value},
				},
			}

			err := validateMaxCapacityPerRow("collection", arrayField)
			assertParameterParseError(t, err, tc.cause, tc.value, "arr", common.MaxCapacityKey)
		})
	}

	t.Run("max capacity exceed max", func(t *testing.T) {
		arrayField := &schemapb.FieldSchema{
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Int64,
			TypeParams: []*commonpb.KeyValuePair{
				{
					Key:   common.MaxCapacityKey,
					Value: "4097",
				},
			},
		}

		err := validateMaxCapacityPerRow("collection", arrayField)
		assert.Error(t, err)
	})

	t.Run("custom max capacity", func(t *testing.T) {
		paramtable.Init()
		err := paramtable.Get().Save(paramtable.Get().ProxyCfg.MaxArrayCapacity.Key, "5000")
		assert.NoError(t, err)
		defer paramtable.Get().Reset(paramtable.Get().ProxyCfg.MaxArrayCapacity.Key)

		arrayField := &schemapb.FieldSchema{
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Int64,
			TypeParams: []*commonpb.KeyValuePair{
				{
					Key:   common.MaxCapacityKey,
					Value: "5000",
				},
			},
		}

		err = validateMaxCapacityPerRow("collection", arrayField)
		assert.NoError(t, err)
	})
}

func Test_validateMaxLengthPerRow(t *testing.T) {
	paramtable.Init()

	t.Run("normal case", func(t *testing.T) {
		err := validateMaxLengthPerRow("collection", "field", schemapb.DataType_VarChar, []*commonpb.KeyValuePair{
			{
				Key:   common.MaxLengthKey,
				Value: "100",
			},
		})
		assert.NoError(t, err)
	})

	for _, tc := range []struct {
		name  string
		value string
		cause error
	}{
		{name: "max length not int", value: "()", cause: strconv.ErrSyntax},
		{name: "max length overflows int64", value: "9223372036854775808", cause: strconv.ErrRange},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateMaxLengthPerRow("collection", "arr", schemapb.DataType_VarChar, []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: tc.value},
			})
			assertParameterParseError(t, err, tc.cause, tc.value, "arr", common.MaxLengthKey)
		})
	}

	t.Run("no max length", func(t *testing.T) {
		err := validateMaxLengthPerRow("collection", "field", schemapb.DataType_VarChar, nil)
		assert.Error(t, err)
	})
}

func assertParameterParseError(t *testing.T, err, cause error, value, fieldName, paramKey string) {
	t.Helper()
	// Keep the input-error classification and field context while preserving
	// the original parse failure for callers inspecting the error chain.
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.ErrorIs(t, err, cause)
	var parseErr *strconv.NumError
	require.ErrorAs(t, err, &parseErr)
	assert.Equal(t, value, parseErr.Num)
	status := merr.Status(err)
	assert.Equal(t, int32(1100), status.GetCode())
	assert.Equal(t, merr.InputError, merr.GetErrorType(err))
	assert.Equal(t, "true", status.GetExtraInfo()[merr.InputErrorFlagKey])
	assert.False(t, merr.IsRetryableErr(err))
	assert.False(t, status.GetRetriable())
	expectedReason := fmt.Sprintf("the value for %s of field %s must be an integer: %s", paramKey, fieldName, parseErr.Error())
	assert.Equal(t, expectedReason, status.GetReason())
	assert.Equal(t, expectedReason, status.GetDetail())
}

func TestValidateFieldsInStruct(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "test_collection",
	}

	t.Run("valid array field", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:        "valid_array",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Int32,
			TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
		}
		err := ValidateFieldsInStruct(field, schema)
		assert.NoError(t, err)
	})

	t.Run("invalid evictable value", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:        "invalid_evictable",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Int32,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxCapacityKey, Value: "100"},
				{Key: common.EvictableKey, Value: "not-bool"},
			},
		}
		err := ValidateFieldsInStruct(field, schema)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "invalid evictable value for field invalid_evictable")
	})

	t.Run("valid array of vector field", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:        "valid_array_vector",
			DataType:    schemapb.DataType_ArrayOfVector,
			ElementType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "128"},
				{Key: common.MaxCapacityKey, Value: "100"},
			},
		}
		err := ValidateFieldsInStruct(field, schema)
		assert.NoError(t, err)
	})

	t.Run("invalid field name", func(t *testing.T) {
		testCases := []struct {
			name     string
			expected string
		}{
			{"", "field name should not be empty"},
			{"123abc", "The first character of a field name must be an underscore or letter"},
			{"abc-def", "Field name can only contain numbers, letters, and underscores"},
		}

		for _, tc := range testCases {
			field := &schemapb.FieldSchema{
				Name:        tc.name,
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_Int32,
			}
			err := ValidateFieldsInStruct(field, schema)
			assert.Error(t, err)
			assert.Contains(t, err.Error(), tc.expected)
		}
	})

	t.Run("invalid data type", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:     "invalid_type",
			DataType: schemapb.DataType_Int32, // Not array or array of vector
		}
		err := ValidateFieldsInStruct(field, schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "fields in StructArrayField can only be array or array of struct")
	})

	t.Run("JSON not supported in struct", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:        "json_field",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_JSON,
		}
		err := ValidateFieldsInStruct(field, schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "is not supported")
	})

	t.Run("old-style nested element_type not supported", func(t *testing.T) {
		testCases := []struct {
			elementType schemapb.DataType
			expected    string
		}{
			{schemapb.DataType_ArrayOfStruct, "nested ArrayOfStruct is not supported"},
			{schemapb.DataType_ArrayOfVector, "nested ArrayOfVector is not supported"},
			{schemapb.DataType_Array, "nested array field nested_array must specify type_schema"},
		}

		for _, tc := range testCases {
			field := &schemapb.FieldSchema{
				Name:        "nested_array",
				DataType:    schemapb.DataType_Array,
				ElementType: tc.elementType,
			}
			err := ValidateFieldsInStruct(field, schema)
			assert.Error(t, err)
			assert.Contains(t, err.Error(), tc.expected)
		}
	})

	t.Run("array field with vector element type", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:        "array_with_vector",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_FloatVector,
		}
		err := ValidateFieldsInStruct(field, schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "element type FloatVector is not supported")
	})

	t.Run("array of vector field with non-vector element type", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:        "array_vector_with_scalar",
			DataType:    schemapb.DataType_ArrayOfVector,
			ElementType: schemapb.DataType_Int32,
		}
		err := ValidateFieldsInStruct(field, schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "only fixed dimension vector types are supported")
	})

	t.Run("array of vector missing dimension", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:        "array_vector_no_dim",
			DataType:    schemapb.DataType_ArrayOfVector,
			ElementType: schemapb.DataType_FloatVector,
			TypeParams:  []*commonpb.KeyValuePair{}, // No dimension specified
		}
		err := ValidateFieldsInStruct(field, schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "dimension is not defined in field")
	})

	t.Run("array of vector with invalid dimension", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:        "array_vector_invalid_dim",
			DataType:    schemapb.DataType_ArrayOfVector,
			ElementType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "not_a_number"},
			},
		}
		err := ValidateFieldsInStruct(field, schema)
		assert.Error(t, err)
	})

	t.Run("varchar array without max_length", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:        "varchar_array_no_max_length",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_VarChar,
			TypeParams:  []*commonpb.KeyValuePair{}, // No max_length specified
		}
		err := ValidateFieldsInStruct(field, schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "type param(max_length) should be specified")
	})

	t.Run("varchar array with valid max_length", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:        "varchar_array_valid",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "100"},
				{Key: common.MaxCapacityKey, Value: "100"},
			},
		}
		err := ValidateFieldsInStruct(field, schema)
		assert.NoError(t, err)
	})

	t.Run("varchar array with invalid max_length", func(t *testing.T) {
		// Test with max_length exceeding limit
		field := &schemapb.FieldSchema{
			Name:        "varchar_array_invalid_length",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "99999999"}, // Exceeds limit
			},
		}
		err := ValidateFieldsInStruct(field, schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "the maximum length specified for the field")
	})

	t.Run("nullable field in struct is allowed", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:        "nullable_field",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Int32,
			Nullable:    true,
			TypeParams:  []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}},
		}
		err := ValidateFieldsInStruct(field, schema)
		assert.NoError(t, err)
	})

	// t.Run("sparse float vector in array of vector", func(t *testing.T) {
	// 	// Note: ArrayOfVector with sparse vector element type still requires dimension
	// 	// because validateDimension checks the field's DataType (ArrayOfVector), not ElementType
	// 	field := &schemapb.FieldSchema{
	// 		Name:        "sparse_vector_array",
	// 		DataType:    schemapb.DataType_ArrayOfVector,
	// 		ElementType: schemapb.DataType_SparseFloatVector,
	// 		TypeParams:  []*commonpb.KeyValuePair{},
	// 	}
	// 	err := ValidateFieldsInStruct(field, schema)
	// 	assert.Error(t, err)
	// 	assert.Contains(t, err.Error(), "dimension is not defined")
	// })

	t.Run("array with various scalar element types", func(t *testing.T) {
		validScalarTypes := []schemapb.DataType{
			schemapb.DataType_Bool,
			schemapb.DataType_Int8,
			schemapb.DataType_Int16,
			schemapb.DataType_Int32,
			schemapb.DataType_Int64,
			schemapb.DataType_Float,
			schemapb.DataType_Double,
		}

		for _, dt := range validScalarTypes {
			field := &schemapb.FieldSchema{
				Name:        "array_" + dt.String(),
				DataType:    schemapb.DataType_Array,
				ElementType: dt,
				TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
			}
			err := ValidateFieldsInStruct(field, schema)
			assert.NoError(t, err)
		}
	})

	t.Run("array of vector with various vector types", func(t *testing.T) {
		validVectorTypes := []schemapb.DataType{
			schemapb.DataType_FloatVector,
			// schemapb.DataType_BinaryVector,
			// schemapb.DataType_Float16Vector,
			// schemapb.DataType_BFloat16Vector,
			// Note: SparseFloatVector is excluded because validateDimension checks
			// the field's DataType (ArrayOfVector), not ElementType, so it still requires dimension
		}

		for _, vt := range validVectorTypes {
			field := &schemapb.FieldSchema{
				Name:        "vector_array_" + vt.String(),
				DataType:    schemapb.DataType_ArrayOfVector,
				ElementType: vt,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
					{Key: common.MaxCapacityKey, Value: "100"},
				},
			}
			err := ValidateFieldsInStruct(field, schema)
			assert.NoError(t, err)
		}
	})
}

func TestValidateEvictableProperties(t *testing.T) {
	schema := &schemapb.CollectionSchema{Name: "test_collection"}

	t.Run("ordinary field rejects invalid evictable", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:       "scalar",
			DataType:   schemapb.DataType_Int64,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "1"}},
		}
		err := ValidateField(field, schema)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "invalid evictable value for field scalar")
	})

	t.Run("ordinary field rejects collection-only key", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name:       "scalar",
			DataType:   schemapb.DataType_Int64,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.EvictableScalarFieldKey, Value: "false"}},
		}
		err := ValidateField(field, schema)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "only allowed at collection level")
	})

	t.Run("struct field rejects invalid evictable", func(t *testing.T) {
		structField := &schemapb.StructArrayFieldSchema{
			Name:       "profile",
			TypeParams: []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "not-bool"}},
			Fields: []*schemapb.FieldSchema{
				{
					Name:        "ints",
					DataType:    schemapb.DataType_Array,
					ElementType: schemapb.DataType_Int64,
					TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
				},
			},
		}
		err := ValidateStructArrayField(structField, schema)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "invalid evictable value for struct field profile")
	})

	for _, value := range []string{"true", "false"} {
		t.Run("canonical value "+value+" accepted", func(t *testing.T) {
			field := &schemapb.FieldSchema{
				Name:       "scalar",
				DataType:   schemapb.DataType_Int64,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: value}},
			}
			assert.NoError(t, ValidateField(field, schema))
		})
	}
}

func TestValidateStructArrayField_MaxCapacity(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "test_collection",
	}

	t.Run("missing max_capacity is rejected", func(t *testing.T) {
		structField := &schemapb.StructArrayFieldSchema{
			Name: "my_struct",
			Fields: []*schemapb.FieldSchema{
				{
					Name:        "sub_a",
					DataType:    schemapb.DataType_Array,
					ElementType: schemapb.DataType_Int32,
				},
			},
		}

		err := ValidateStructArrayField(structField, schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "type param(max_capacity) should be specified")
		assert.Contains(t, err.Error(), "sub_a")
	})

	t.Run("different max_capacity values in same struct are rejected", func(t *testing.T) {
		structField := &schemapb.StructArrayFieldSchema{
			Name: "my_struct",
			Fields: []*schemapb.FieldSchema{
				{
					Name:        "sub_a",
					DataType:    schemapb.DataType_Array,
					ElementType: schemapb.DataType_Int32,
					TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
				},
				{
					Name:        "sub_b",
					DataType:    schemapb.DataType_ArrayOfVector,
					ElementType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.DimKey, Value: "128"},
						{Key: common.MaxCapacityKey, Value: "200"},
					},
				},
			},
		}

		err := ValidateStructArrayField(structField, schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "same max_capacity")
		assert.Contains(t, err.Error(), "my_struct")
		assert.Contains(t, err.Error(), "sub_b")
	})
}

func TestValidateStructArrayField_NullablePropagation(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}

	t.Run("nullable struct propagates to sub-fields", func(t *testing.T) {
		structField := &schemapb.StructArrayFieldSchema{
			Name:     "my_struct",
			Nullable: true,
			Fields: []*schemapb.FieldSchema{
				{
					Name:        "sub_a",
					DataType:    schemapb.DataType_Array,
					ElementType: schemapb.DataType_Int32,
					TypeParams:  []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}},
				},
				{
					Name:        "sub_b",
					DataType:    schemapb.DataType_Array,
					ElementType: schemapb.DataType_VarChar,
					TypeParams:  []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}, {Key: "max_length", Value: "256"}},
				},
			},
		}

		err := ValidateStructArrayField(structField, schema)
		require.NoError(t, err)

		for _, subField := range structField.Fields {
			assert.True(t, subField.GetNullable(), "sub-field %s should be nullable after propagation", subField.Name)
		}
	})

	t.Run("non-nullable struct rejects nullable sub-fields", func(t *testing.T) {
		structField := &schemapb.StructArrayFieldSchema{
			Name:     "my_struct",
			Nullable: false,
			Fields: []*schemapb.FieldSchema{
				{
					Name:        "sub_a",
					DataType:    schemapb.DataType_Array,
					ElementType: schemapb.DataType_Int32,
					Nullable:    true,
					TypeParams:  []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}},
				},
			},
		}

		err := ValidateStructArrayField(structField, schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "cannot be nullable individually")
	})

	t.Run("non-nullable struct with non-nullable sub-fields passes", func(t *testing.T) {
		structField := &schemapb.StructArrayFieldSchema{
			Name:     "my_struct",
			Nullable: false,
			Fields: []*schemapb.FieldSchema{
				{
					Name:        "sub_a",
					DataType:    schemapb.DataType_Array,
					ElementType: schemapb.DataType_Int32,
					TypeParams:  []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}},
				},
			},
		}

		err := ValidateStructArrayField(structField, schema)
		assert.NoError(t, err)
	})
}

func TestValidateFieldNestedArrayElementNullable(t *testing.T) {
	schema := &schemapb.CollectionSchema{Name: "test_collection"}
	nestedField := func(element *schemapb.TypeSchema) *schemapb.FieldSchema {
		rootParams := []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}}
		return &schemapb.FieldSchema{
			Name:        "nested_array",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Array,
			TypeParams:  rootParams,
			TypeSchema:  testArrayTypeSchema(element, rootParams...),
		}
	}
	innerArray := func() *schemapb.TypeSchema {
		return testArrayTypeSchema(
			&schemapb.TypeSchema{Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64}},
			&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "10"},
		)
	}

	t.Run("nullable nested array element matches element_nullable", func(t *testing.T) {
		child := innerArray()
		child.Nullable = true
		field := nestedField(child)
		field.ElementNullable = true
		require.NoError(t, ValidateFieldsInStruct(field, schema))
	})

	t.Run("nullable nested array element without element_nullable is rejected", func(t *testing.T) {
		child := innerArray()
		child.Nullable = true
		field := nestedField(child)
		require.ErrorContains(t, ValidateFieldsInStruct(field, schema),
			"inner nullable=true must match element_nullable=false")
	})

	t.Run("nested element nullable at top level is rejected", func(t *testing.T) {
		field := nestedField(innerArray())
		field.ElementNullable = true
		require.ErrorContains(t, ValidateField(field, schema),
			"nested array can only be in a struct array field")
	})
}

func TestValidateStructArrayFieldNestedNullable(t *testing.T) {
	schema := &schemapb.CollectionSchema{Name: "test_collection"}
	for _, rowNullable := range []bool{false, true} {
		for _, elementNullable := range []bool{false, true} {
			for _, leafNullable := range []bool{false, true} {
				field := &schemapb.FieldSchema{
					Name: "nested", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array,
					ElementNullable: elementNullable,
					TypeSchema: testArrayTypeSchema(
						testArrayTypeSchema(&schemapb.TypeSchema{
							Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64}, Nullable: leafNullable,
						}, &commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "10"}),
						&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "100"}),
				}
				field.TypeSchema.GetArrayElement().Nullable = elementNullable
				structField := &schemapb.StructArrayFieldSchema{Name: "items", Nullable: rowNullable, Fields: []*schemapb.FieldSchema{field}}
				require.NoError(t, ValidateStructArrayField(structField, schema))
				require.Equal(t, rowNullable, field.GetNullable())
				require.Equal(t, rowNullable, field.GetTypeSchema().GetNullable())
				require.Equal(t, elementNullable, field.GetTypeSchema().GetArrayElement().GetNullable())
				require.Equal(t, leafNullable, field.GetTypeSchema().GetArrayElement().GetArrayElement().GetNullable())
			}
		}
	}

	field := &schemapb.FieldSchema{
		Name: "nested", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array,
		ElementNullable: true,
		TypeSchema: testArrayTypeSchema(testArrayTypeSchema(
			&schemapb.TypeSchema{Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64}},
			&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "10"}),
			&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "100"}),
	}
	err := ValidateStructArrayField(&schemapb.StructArrayFieldSchema{Name: "items", Fields: []*schemapb.FieldSchema{field}}, schema)
	require.ErrorContains(t, err, "inner nullable=false must match element_nullable=true")

	single := &schemapb.FieldSchema{
		Name: "single", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
		ElementNullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
	}
	require.NoError(t, ValidateStructArrayField(&schemapb.StructArrayFieldSchema{Name: "items", Nullable: true, Fields: []*schemapb.FieldSchema{single}}, schema))
	require.True(t, single.GetNullable())
	require.NoError(t, ValidateField(single, schema))
}

func TestValidateCollectionDescription(t *testing.T) {
	maxLength := paramtable.Get().ProxyCfg.MaxCollectionDescriptionLength.GetAsInt()
	tests := []struct {
		name        string
		description string
		wantErr     bool
	}{
		{
			name:        "empty description",
			description: "",
		},
		{
			name:        "exactly max bytes",
			description: strings.Repeat("a", maxLength),
		},
		{
			name:        "over max bytes",
			description: strings.Repeat("a", maxLength+1),
			wantErr:     true,
		},
		{
			name:        "cjk rune count under max but byte length over max",
			description: strings.Repeat("中", maxLength/3+1),
			wantErr:     true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateCollectionDescription(test.description)
			if test.wantErr {
				assert.ErrorIs(t, err, merr.ErrParameterInvalid)
				return
			}
			assert.NoError(t, err)
		})
	}

	t.Run("uses refreshable paramtable limit", func(t *testing.T) {
		old := paramtable.Get().ProxyCfg.MaxCollectionDescriptionLength.SwapTempValue("3")
		defer paramtable.Get().ProxyCfg.MaxCollectionDescriptionLength.SwapTempValue(old)

		err := validateCollectionDescription("abcd")
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})
}

func TestValidateDuplicatedFieldName(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "abc"},
			{Name: "def"},
		},
	}
	assert.Nil(t, validateDuplicatedFieldName(schema))
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
		Name: "abc",
	})
	assert.NotNil(t, validateDuplicatedFieldName(schema))
}

func TestValidateDuplicatedFieldNameWithStructArrayField(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "abc"},
			{Name: "def"},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				Name: "struct1",
				Fields: []*schemapb.FieldSchema{
					{Name: "abc2"},
					{Name: "def2"},
				},
			},
		},
	}
	assert.Nil(t, validateDuplicatedFieldName(schema))
	schema.StructArrayFields[0].Fields = append(schema.StructArrayFields[0].Fields, &schemapb.FieldSchema{
		Name: "abc",
	})
	assert.NotNil(t, validateDuplicatedFieldName(schema))
}

func TestValidatePrimaryKey(t *testing.T) {
	boolField := &schemapb.FieldSchema{
		Name:         "boolField",
		IsPrimaryKey: false,
		DataType:     schemapb.DataType_Bool,
	}

	int64Field := &schemapb.FieldSchema{
		Name:         "int64Field",
		IsPrimaryKey: false,
		DataType:     schemapb.DataType_Int64,
	}

	VarCharField := &schemapb.FieldSchema{
		Name:         "VarCharField",
		IsPrimaryKey: false,
		DataType:     schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{
			{
				Key:   common.MaxLengthKey,
				Value: "100",
			},
		},
	}

	// test collection without pk field
	assert.Error(t, validatePrimaryKey(&schemapb.CollectionSchema{
		Name:        "coll1",
		Description: "",
		AutoID:      true,
		Fields:      []*schemapb.FieldSchema{boolField},
	}))

	// test collection with int64 field ad pk
	int64Field.IsPrimaryKey = true
	assert.Nil(t, validatePrimaryKey(&schemapb.CollectionSchema{
		Name:        "coll1",
		Description: "",
		AutoID:      true,
		Fields:      []*schemapb.FieldSchema{boolField, int64Field},
	}))

	// test collection with varChar field as pk
	VarCharField.IsPrimaryKey = true
	assert.Nil(t, validatePrimaryKey(&schemapb.CollectionSchema{
		Name:        "coll1",
		Description: "",
		AutoID:      true,
		Fields:      []*schemapb.FieldSchema{boolField, VarCharField},
	}))

	// test collection with multi pk field
	assert.Error(t, validatePrimaryKey(&schemapb.CollectionSchema{
		Name:        "coll1",
		Description: "",
		AutoID:      true,
		Fields:      []*schemapb.FieldSchema{boolField, int64Field, VarCharField},
	}))

	// test collection with varChar field as primary and autoID = true
	VarCharField.AutoID = true
	assert.Nil(t, validatePrimaryKey(&schemapb.CollectionSchema{
		Name:        "coll1",
		Description: "",
		AutoID:      true,
		Fields:      []*schemapb.FieldSchema{boolField, VarCharField},
	}))
}

func TestValidateFieldType(t *testing.T) {
	type testCase struct {
		dt       schemapb.DataType
		et       schemapb.DataType
		validate bool
	}
	cases := []testCase{
		{
			dt:       schemapb.DataType_Bool,
			validate: true,
		},
		{
			dt:       schemapb.DataType_Int8,
			validate: true,
		},
		{
			dt:       schemapb.DataType_Int16,
			validate: true,
		},
		{
			dt:       schemapb.DataType_Int32,
			validate: true,
		},
		{
			dt:       schemapb.DataType_Int64,
			validate: true,
		},
		{
			dt:       schemapb.DataType_Float,
			validate: true,
		},
		{
			dt:       schemapb.DataType_Double,
			validate: true,
		},
		{
			dt:       schemapb.DataType_FloatVector,
			validate: true,
		},
		{
			dt:       schemapb.DataType_BinaryVector,
			validate: true,
		},
		{
			dt:       schemapb.DataType_None,
			validate: false,
		},
		{
			dt:       schemapb.DataType_VarChar,
			validate: true,
		},
		{
			dt:       schemapb.DataType_String,
			validate: false,
		},
		{
			dt:       schemapb.DataType_Array,
			et:       schemapb.DataType_Bool,
			validate: true,
		},
		{
			dt:       schemapb.DataType_Array,
			et:       schemapb.DataType_Int8,
			validate: true,
		},
		{
			dt:       schemapb.DataType_Array,
			et:       schemapb.DataType_Int16,
			validate: true,
		},
		{
			dt:       schemapb.DataType_Array,
			et:       schemapb.DataType_Int32,
			validate: true,
		},
		{
			dt:       schemapb.DataType_Array,
			et:       schemapb.DataType_Int64,
			validate: true,
		},
		{
			dt:       schemapb.DataType_Array,
			et:       schemapb.DataType_Float,
			validate: true,
		},
		{
			dt:       schemapb.DataType_Array,
			et:       schemapb.DataType_Double,
			validate: true,
		},
		{
			dt:       schemapb.DataType_Array,
			et:       schemapb.DataType_VarChar,
			validate: true,
		},
		{
			dt:       schemapb.DataType_Array,
			et:       schemapb.DataType_String,
			validate: false,
		},
		{
			dt:       schemapb.DataType_Array,
			et:       schemapb.DataType_None,
			validate: false,
		},
		{
			dt:       schemapb.DataType_Array,
			et:       schemapb.DataType_JSON,
			validate: false,
		},
		{
			dt:       schemapb.DataType_Array,
			et:       schemapb.DataType_Array,
			validate: false,
		},
		{
			dt:       schemapb.DataType_Array,
			et:       schemapb.DataType_FloatVector,
			validate: false,
		},
		{
			dt:       schemapb.DataType_Array,
			et:       schemapb.DataType_BinaryVector,
			validate: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.dt.String(), func(t *testing.T) {
			sch := &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						DataType:    tc.dt,
						ElementType: tc.et,
					},
				},
			}
			err := validateFieldType(sch)
			if tc.validate {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}

	t.Run("top-level nested array with type schema", func(t *testing.T) {
		sch := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					DataType:    schemapb.DataType_Array,
					ElementType: schemapb.DataType_Array,
					TypeSchema: testArrayTypeSchema(
						testArrayTypeSchema(&schemapb.TypeSchema{
							Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64},
						}, &commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "32"}),
						&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "32"},
					),
				},
			},
		}
		err := validateFieldType(sch)
		require.ErrorContains(t, err, "nested array can only be in a struct array field")
	})
}

func TestValidateMultipleVectorFields(t *testing.T) {
	// case1, no vector field
	schema1 := &schemapb.CollectionSchema{}
	assert.NoError(t, validateMultipleVectorFields(schema1))

	// case2, only one vector field
	schema2 := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				Name:     "case2",
				DataType: schemapb.DataType_FloatVector,
			},
		},
	}
	assert.NoError(t, validateMultipleVectorFields(schema2))

	// case3, multiple vectors
	schema3 := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				Name:     "case3_f",
				DataType: schemapb.DataType_FloatVector,
			},
			{
				Name:     "case3_b",
				DataType: schemapb.DataType_BinaryVector,
			},
		},
	}
	if enableMultipleVectorFields {
		assert.NoError(t, validateMultipleVectorFields(schema3))
	} else {
		assert.Error(t, validateMultipleVectorFields(schema3))
	}
}

// Regression for #49314: user-supplied field named __virtual_pk__ (or
// RowID / Timestamp) must be rejected at CreateCollection to keep the
// system namespace clean. Covers regular fields and struct-array
// fields (both the struct name and its inner fields).
func TestValidateReservedFieldNames(t *testing.T) {
	// Accepts non-reserved names.
	ok := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "id"},
			{Name: "embedding"},
		},
	}
	assert.NoError(t, validateReservedFieldNames(ok))

	for _, reserved := range []string{
		common.VirtualPKFieldName,
		common.RowIDFieldName,
		common.TimeStampFieldName,
	} {
		s := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{Name: reserved, DataType: schemapb.DataType_Int64},
			},
		}
		err := validateReservedFieldNames(s)
		assert.Error(t, err, "reserved name %q must be rejected", reserved)
		assert.Contains(t, err.Error(), "reserved")
	}

	// Struct-array field name collision.
	s := &schemapb.CollectionSchema{
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{Name: common.VirtualPKFieldName, Fields: []*schemapb.FieldSchema{{Name: "a"}}},
		},
	}
	assert.Error(t, validateReservedFieldNames(s))

	// Struct-array inner field name collision.
	s2 := &schemapb.CollectionSchema{
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{Name: "ok_struct", Fields: []*schemapb.FieldSchema{{Name: common.RowIDFieldName}}},
		},
	}
	assert.Error(t, validateReservedFieldNames(s2))
}

func TestInjectVirtualPKForExternalCollection(t *testing.T) {
	t.Run("NoPKExists_InjectsVirtualPK", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name:           "test_ext_coll",
			ExternalSource: "s3://bucket/data",
			Fields: []*schemapb.FieldSchema{
				{Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
				{Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec_col"},
			},
		}

		err := injectVirtualPKForExternalCollection(schema)
		assert.NoError(t, err)

		// Virtual PK should be prepended as first field
		assert.Len(t, schema.Fields, 3)
		vpk := schema.Fields[0]
		assert.Equal(t, common.VirtualPKFieldName, vpk.Name)
		assert.Equal(t, schemapb.DataType_Int64, vpk.DataType)
		assert.True(t, vpk.IsPrimaryKey)
		assert.True(t, vpk.AutoID)

		// Original fields remain unchanged
		assert.Equal(t, "text", schema.Fields[1].Name)
		assert.Equal(t, "vec", schema.Fields[2].Name)
	})

	t.Run("PKAlreadyExists_NoInjection", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{Name: "my_pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{Name: "vec", DataType: schemapb.DataType_FloatVector},
			},
		}

		err := injectVirtualPKForExternalCollection(schema)
		assert.NoError(t, err)

		// No virtual PK injected — only 2 fields remain
		assert.Len(t, schema.Fields, 2)
		assert.Equal(t, "my_pk", schema.Fields[0].Name)
	})

	t.Run("EmptyFields_InjectsVirtualPK", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{},
		}

		err := injectVirtualPKForExternalCollection(schema)
		assert.NoError(t, err)

		assert.Len(t, schema.Fields, 1)
		assert.Equal(t, common.VirtualPKFieldName, schema.Fields[0].Name)
		assert.True(t, schema.Fields[0].IsPrimaryKey)
	})

	t.Run("VirtualPKFieldID_IsZero", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec_col"},
			},
		}

		err := injectVirtualPKForExternalCollection(schema)
		assert.NoError(t, err)

		// FieldID should be 0 (assigned by RootCoord later)
		assert.Equal(t, int64(0), schema.Fields[0].FieldID)
	})
}

func Test_isCollectionIsLoaded(t *testing.T) {
	ctx := context.Background()
	t.Run("normal", func(t *testing.T) {
		collID := int64(1)
		mixc := &mocks.MockMixCoordClient{}
		successStatus := &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}
		mixc.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(successStatus, nil)
		mixc.EXPECT().GetShardLeaders(mock.Anything, mock.Anything).Return(&querypb.GetShardLeadersResponse{
			Status: successStatus,
			Shards: []*querypb.ShardLeadersList{
				{
					ChannelName: "channel-1",
					NodeIds:     []int64{1, 2, 3},
					NodeAddrs:   []string{"localhost:9000", "localhost:9001", "localhost:9002"},
					Serviceable: []bool{true, true, true},
				},
			},
		}, nil)
		mixc.EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{
			Status:        successStatus,
			CollectionIDs: []int64{collID, 10, 100},
		}, nil)
		loaded, err := isCollectionLoaded(ctx, mixc, collID)
		assert.NoError(t, err)
		assert.True(t, loaded)
	})

	t.Run("error", func(t *testing.T) {
		collID := int64(1)
		mixc := &mocks.MockMixCoordClient{}
		successStatus := &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}
		mixc.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(successStatus, nil)
		mixc.EXPECT().GetShardLeaders(mock.Anything, mock.Anything).Return(&querypb.GetShardLeadersResponse{
			Status: successStatus,
			Shards: []*querypb.ShardLeadersList{
				{
					ChannelName: "channel-1",
					NodeIds:     []int64{1, 2, 3},
					NodeAddrs:   []string{"localhost:9000", "localhost:9001", "localhost:9002"},
					Serviceable: []bool{true, true, true},
				},
			},
		}, nil)
		mixc.EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{
			Status:        successStatus,
			CollectionIDs: []int64{collID},
		}, errors.New("error"))
		loaded, err := isCollectionLoaded(ctx, mixc, collID)
		assert.Error(t, err)
		assert.False(t, loaded)
	})

	t.Run("fail", func(t *testing.T) {
		collID := int64(1)
		mixc := &mocks.MockMixCoordClient{}
		successStatus := &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}
		mixc.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(successStatus, nil)
		mixc.EXPECT().GetShardLeaders(mock.Anything, mock.Anything).Return(&querypb.GetShardLeadersResponse{
			Status: successStatus,
			Shards: []*querypb.ShardLeadersList{
				{
					ChannelName: "channel-1",
					NodeIds:     []int64{1, 2, 3},
					NodeAddrs:   []string{"localhost:9000", "localhost:9001", "localhost:9002"},
					Serviceable: []bool{true, true, true},
				},
			},
		}, nil)
		mixc.EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{
			Status: &commonpb.Status{
				ErrorCode: commonpb.ErrorCode_UnexpectedError,
				Reason:    "fail reason",
			},
			CollectionIDs: []int64{collID},
		}, nil)
		loaded, err := isCollectionLoaded(ctx, mixc, collID)
		assert.Error(t, err)
		assert.False(t, loaded)
	})
}

func Test_isPartitionIsLoaded(t *testing.T) {
	ctx := context.Background()
	t.Run("normal", func(t *testing.T) {
		collID := int64(1)
		partID := int64(2)
		mixc := &mocks.MockMixCoordClient{}
		successStatus := &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}
		mixc.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(successStatus, nil)
		mixc.EXPECT().GetShardLeaders(mock.Anything, mock.Anything).Return(&querypb.GetShardLeadersResponse{
			Status: successStatus,
			Shards: []*querypb.ShardLeadersList{
				{
					ChannelName: "channel-1",
					NodeIds:     []int64{1, 2, 3},
					NodeAddrs:   []string{"localhost:9000", "localhost:9001", "localhost:9002"},
					Serviceable: []bool{true, true, true},
				},
			},
		}, nil)
		mixc.EXPECT().ShowLoadPartitions(mock.Anything, mock.Anything).Return(&querypb.ShowPartitionsResponse{
			Status:       merr.Success(),
			PartitionIDs: []int64{partID},
		}, nil)
		loaded, err := isPartitionLoaded(ctx, mixc, collID, partID)
		assert.NoError(t, err)
		assert.True(t, loaded)
	})

	t.Run("error", func(t *testing.T) {
		collID := int64(1)
		partID := int64(2)
		mixCoord := &mocks.MockMixCoordClient{}
		successStatus := &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}
		mixCoord.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(successStatus, nil)
		mixCoord.EXPECT().GetShardLeaders(mock.Anything, mock.Anything).Return(&querypb.GetShardLeadersResponse{
			Status: successStatus,
			Shards: []*querypb.ShardLeadersList{
				{
					ChannelName: "channel-1",
					NodeIds:     []int64{1, 2, 3},
					NodeAddrs:   []string{"localhost:9000", "localhost:9001", "localhost:9002"},
					Serviceable: []bool{true, true, true},
				},
			},
		}, nil)
		mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.Anything).Return(&querypb.ShowPartitionsResponse{
			Status:       merr.Success(),
			PartitionIDs: []int64{partID},
		}, errors.New("error"))
		loaded, err := isPartitionLoaded(ctx, mixCoord, collID, partID)
		assert.Error(t, err)
		assert.False(t, loaded)
	})

	t.Run("fail", func(t *testing.T) {
		collID := int64(1)
		partID := int64(2)
		mixCoord := &mocks.MockMixCoordClient{}
		successStatus := &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}
		mixCoord.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(successStatus, nil)
		mixCoord.EXPECT().GetShardLeaders(mock.Anything, mock.Anything).Return(&querypb.GetShardLeadersResponse{
			Status: successStatus,
			Shards: []*querypb.ShardLeadersList{
				{
					ChannelName: "channel-1",
					NodeIds:     []int64{1, 2, 3},
					NodeAddrs:   []string{"localhost:9000", "localhost:9001", "localhost:9002"},
					Serviceable: []bool{true, true, true},
				},
			},
		}, nil)
		mixCoord.EXPECT().ShowLoadPartitions(mock.Anything, mock.Anything).Return(&querypb.ShowPartitionsResponse{
			Status: &commonpb.Status{
				ErrorCode: commonpb.ErrorCode_UnexpectedError,
				Reason:    "fail reason",
			},
			PartitionIDs: []int64{partID},
		}, nil)
		loaded, err := isPartitionLoaded(ctx, mixCoord, collID, partID)
		assert.Error(t, err)
		assert.False(t, loaded)
	})
}
