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

package json

import (
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type RowParserSuite struct {
	suite.Suite

	autoID      bool
	hasNullable bool
	hasDynamic  bool
}

type testCase struct {
	name             string
	content          any
	dontCheckDynamic bool
}

func (suite *RowParserSuite) SetupTest() {
	// default suite params
	suite.autoID = true
	suite.hasNullable = true
	suite.hasDynamic = true
}

func (suite *RowParserSuite) createAllTypesSchema() *schemapb.CollectionSchema {
	structArray := &schemapb.StructArrayFieldSchema{
		FieldID: 110,
		Name:    "struct_array",
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:     111,
				Name:        "struct_array[sub_float_vector]",
				DataType:    schemapb.DataType_ArrayOfVector,
				ElementType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "2",
					},
					{
						Key:   "max_capacity",
						Value: "4",
					},
				},
			},
			{
				FieldID:     112,
				Name:        "struct_array[sub_str]",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   "max_capacity",
						Value: "4",
					},
					{
						Key:   "max_length",
						Value: "8",
					},
				},
			},
		},
	}

	schema := &schemapb.CollectionSchema{
		EnableDynamicField: suite.hasDynamic,
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      1,
				Name:         "id",
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_Int64,
				AutoID:       suite.autoID,
			},

			{
				FieldID:    21,
				Name:       "float_vector",
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
				Nullable:   suite.hasNullable,
			},
			{
				FieldID:    22,
				Name:       "bin_vector",
				DataType:   schemapb.DataType_BinaryVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "16"}},
				Nullable:   suite.hasNullable,
			},
			{
				FieldID:  23,
				Name:     "sparse_vector",
				DataType: schemapb.DataType_SparseFloatVector,
				Nullable: suite.hasNullable,
			},
			{
				FieldID:    24,
				Name:       "f16_vector",
				DataType:   schemapb.DataType_Float16Vector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
				Nullable:   suite.hasNullable,
			},
			{
				FieldID:    25,
				Name:       "bf16_vector",
				DataType:   schemapb.DataType_BFloat16Vector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
				Nullable:   suite.hasNullable,
			},
			{
				FieldID:    26,
				Name:       "int8_vector",
				DataType:   schemapb.DataType_Int8Vector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
				Nullable:   suite.hasNullable,
			},
			{
				FieldID:          27,
				Name:             "function_sparse_vector",
				DataType:         schemapb.DataType_SparseFloatVector,
				IsFunctionOutput: true,
			},

			{
				FieldID:     50,
				Name:        "array_bool",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_Bool,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   "max_capacity",
						Value: "4",
					},
				},
				Nullable: suite.hasNullable,
			},
			{
				FieldID:     51,
				Name:        "array_int8",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_Int8,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   "max_capacity",
						Value: "4",
					},
				},
				Nullable: suite.hasNullable,
			},
			{
				FieldID:     52,
				Name:        "array_int16",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_Int16,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   "max_capacity",
						Value: "4",
					},
				},
				Nullable: suite.hasNullable,
			},
			{
				FieldID:     53,
				Name:        "array_int32",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_Int32,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   "max_capacity",
						Value: "4",
					},
				},
				Nullable: suite.hasNullable,
			},
			{
				FieldID:     54,
				Name:        "array_int64",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_Int64,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   "max_capacity",
						Value: "4",
					},
				},
				Nullable: suite.hasNullable,
			},
			{
				FieldID:     55,
				Name:        "array_float",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_Float,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   "max_capacity",
						Value: "4",
					},
				},
				Nullable: suite.hasNullable,
			},
			{
				FieldID:     56,
				Name:        "array_double",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_Double,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   "max_capacity",
						Value: "4",
					},
				},
				Nullable: suite.hasNullable,
			},
			{
				FieldID:     57,
				Name:        "array_varchar",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   "max_capacity",
						Value: "4",
					},
					{
						Key:   "max_length",
						Value: "8",
					},
				},
				Nullable: suite.hasNullable,
			},

			{
				FieldID:  101,
				Name:     "bool",
				DataType: schemapb.DataType_Bool,
				Nullable: suite.hasNullable,
			},
			{
				FieldID:  102,
				Name:     "int8",
				DataType: schemapb.DataType_Int8,
				Nullable: suite.hasNullable,
			},
			{
				FieldID:  103,
				Name:     "int16",
				DataType: schemapb.DataType_Int16,
				Nullable: suite.hasNullable,
			},
			{
				FieldID:  104,
				Name:     "int32",
				DataType: schemapb.DataType_Int32,
				Nullable: suite.hasNullable,
			},
			{
				FieldID:  105,
				Name:     "int64",
				DataType: schemapb.DataType_Int64,
				Nullable: suite.hasNullable,
				DefaultValue: &schemapb.ValueField{
					Data: &schemapb.ValueField_LongData{
						LongData: int64(100),
					},
				},
			},
			{
				FieldID:  106,
				Name:     "float",
				DataType: schemapb.DataType_Float,
				Nullable: suite.hasNullable,
			},
			{
				FieldID:  107,
				Name:     "double",
				DataType: schemapb.DataType_Double,
				Nullable: suite.hasNullable,
			},
			{
				FieldID:  108,
				Name:     "varchar",
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   "max_length",
						Value: "8",
					},
				},
				Nullable: suite.hasNullable,
			},
			{
				FieldID:  109,
				Name:     "json",
				DataType: schemapb.DataType_JSON,
				Nullable: suite.hasNullable,
			},
			{
				FieldID:  110,
				Name:     "geometry",
				DataType: schemapb.DataType_Geometry,
				Nullable: suite.hasNullable,
			},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{structArray},
	}

	if suite.hasDynamic {
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
			FieldID:   9999,
			Name:      "$meta",
			DataType:  schemapb.DataType_JSON,
			IsDynamic: true,
		})
	}

	return schema
}

func (suite *RowParserSuite) genAllTypesRowData(resetKey string, resetVal any, deleteKeys ...string) map[string]any {
	rawContent := make(map[string]any)
	if !suite.autoID {
		rawContent["id"] = 1
	}
	rawContent["float_vector"] = []float32{0.1, 0.2}
	rawContent["bin_vector"] = []any{json.Number("44"), json.Number("88")}
	rawContent["f16_vector"] = []any{json.Number("0.2"), json.Number("0.2")}
	rawContent["bf16_vector"] = []any{json.Number("0.3"), json.Number("0.3")}
	rawContent["int8_vector"] = []any{json.Number("1"), json.Number("2")}
	rawContent["sparse_vector"] = map[string]float64{"1": 0.1, "2": 0.2}
	rawContent["array_bool"] = []any{true, false}
	rawContent["array_int8"] = []any{json.Number("1"), json.Number("2")}
	rawContent["array_int16"] = []any{json.Number("1"), json.Number("2")}
	rawContent["array_int32"] = []any{json.Number("1"), json.Number("2")}
	rawContent["array_int64"] = []any{json.Number("1"), json.Number("2")}
	rawContent["array_float"] = []any{json.Number("0.1"), json.Number("0.2")}
	rawContent["array_double"] = []any{json.Number("0.2"), json.Number("0.3")}
	rawContent["array_varchar"] = []string{"aaa", "bbb"}
	rawContent["bool"] = true
	rawContent["int8"] = 8
	rawContent["int16"] = 16
	rawContent["int32"] = 32
	rawContent["int64"] = 64
	rawContent["float"] = 3.14
	rawContent["double"] = 6.28
	rawContent["varchar"] = "test"
	rawContent["json"] = map[string]any{"a": 1}
	rawContent["geometry"] = "POINT (30.123 -10.456)"
	rawContent["x"] = 6
	rawContent["$meta"] = map[string]any{"dynamic": "dummy"}
	rawContent["struct_array"] = []any{
		// struct array element 1
		map[string]any{
			"sub_float_vector": []float32{0.1, 0.2},
			"sub_str":          "hello1",
		},
		// struct array element 2
		map[string]any{
			"sub_float_vector": []float32{0.3, 0.4},
			"sub_str":          "hello2",
		},
	}

	rawContent[resetKey] = resetVal // reset a value
	for _, deleteKey := range deleteKeys {
		delete(rawContent, deleteKey) // delete a key
	}

	var jsonContent map[string]any
	jsonBytes, err := json.Marshal(rawContent)
	assert.NoError(suite.T(), err)
	desc := json.NewDecoder(strings.NewReader(string(jsonBytes)))
	desc.UseNumber()
	err = desc.Decode(&jsonContent)
	assert.NoError(suite.T(), err)
	return jsonContent
}

func compareVectors[T any](t *testing.T, rawVal any, val any, rawConvert func(r interface{}) []T, width int) {
	rv, _ := rawVal.([]interface{})
	stdVec := make([]T, len(rv)*width)
	for i, r := range rv {
		copy(stdVec[i*width:], rawConvert(r))
	}
	assert.Equal(t, stdVec, val.([]T))
}

func compareArrays[T any](t *testing.T, rawVal any, val any, rawConvert func(r interface{}) T) {
	rv, _ := rawVal.([]interface{})
	arr := make([]T, 0, len(rv))
	for _, r := range rv {
		arr = append(arr, rawConvert(r))
	}
	assert.Equal(t, arr, val.([]T))
}

func compareValues(t *testing.T, field *schemapb.FieldSchema, val any) {
	if field.GetDefaultValue() != nil {
		switch field.GetDataType() {
		case schemapb.DataType_Bool:
			assert.Equal(t, field.GetDefaultValue().GetBoolData(), val.(bool))
		case schemapb.DataType_Int8:
			assert.Equal(t, field.GetDefaultValue().GetIntData(), int32(val.(int8)))
		case schemapb.DataType_Int16:
			assert.Equal(t, field.GetDefaultValue().GetIntData(), int32(val.(int16)))
		case schemapb.DataType_Int32:
			assert.Equal(t, field.GetDefaultValue().GetIntData(), val.(int32))
		case schemapb.DataType_Int64:
			assert.Equal(t, field.GetDefaultValue().GetLongData(), val.(int64))
		case schemapb.DataType_Float:
			assert.Equal(t, field.GetDefaultValue().GetFloatData(), val.(float32))
		case schemapb.DataType_Double:
			assert.Equal(t, field.GetDefaultValue().GetDoubleData(), val.(float64))
		case schemapb.DataType_VarChar:
			assert.Equal(t, field.GetDefaultValue().GetStringData(), val.(string))
		case schemapb.DataType_Geometry:
			assert.Equal(t, field.GetDefaultValue().GetStringData(), val.(string))
		default:
		}
	} else if field.GetNullable() {
		assert.Nil(t, val)
	}
}

func (suite *RowParserSuite) runValid(c *testCase) {
	t := suite.T()
	t.Helper()
	t.Log(c.name)

	schema := suite.createAllTypesSchema()
	parser, err := NewRowParser(schema)
	suite.NoError(err)

	row, err := parser.Parse(c.content)
	suite.NoError(err)

	if raw, ok := c.content.(map[string]any); ok {
		if suite.autoID {
			_, ok := row[1]
			suite.False(ok)
		} else {
			val, ok := row[1]
			suite.True(ok)
			id, _ := raw["id"].(json.Number).Int64()
			suite.Equal(id, val)
		}

		for _, field := range schema.GetFields() {
			val, ok := row[field.GetFieldID()]
			if field.GetAutoID() || field.GetIsFunctionOutput() {
				suite.False(ok)
			}

			if !ok || field.GetIsDynamic() {
				continue
			}

			t := suite.T()
			rawVal, ok := raw[field.GetName()]
			if !ok || rawVal == nil {
				compareValues(t, field, val)
				continue
			}

			switch field.GetDataType() {
			case schemapb.DataType_Bool:
				suite.Equal(rawVal, val)
			case schemapb.DataType_Int8:
				v, _ := rawVal.(json.Number).Int64()
				suite.Equal(int8(v), val)
			case schemapb.DataType_Int16:
				v, _ := rawVal.(json.Number).Int64()
				suite.Equal(int16(v), val)
			case schemapb.DataType_Int32:
				v, _ := rawVal.(json.Number).Int64()
				suite.Equal(int32(v), val)
			case schemapb.DataType_Int64:
				v, _ := rawVal.(json.Number).Int64()
				suite.Equal(v, val)
			case schemapb.DataType_Float:
				v, _ := rawVal.(json.Number).Float64()
				suite.Equal(float32(v), val)
			case schemapb.DataType_Double:
				v, _ := rawVal.(json.Number).Float64()
				suite.Equal(v, val)
			case schemapb.DataType_VarChar:
				suite.Equal(rawVal, val)
			case schemapb.DataType_JSON:
				if field.GetName() != "$meta" {
					jsonBytes, _ := json.Marshal(rawVal)
					newStr := string(jsonBytes)
					newStr = strings.ReplaceAll(newStr, `"{`, `{`)
					newStr = strings.ReplaceAll(newStr, `}"`, `}`)
					newStr = strings.ReplaceAll(newStr, `\"`, `"`)
					suite.Equal([]byte(newStr), val)
				}
			case schemapb.DataType_FloatVector:
				compareVectors[float32](t, rawVal, val, func(r interface{}) []float32 {
					v, _ := r.(json.Number).Float64()
					return []float32{float32(v)}
				}, 1)
			case schemapb.DataType_BinaryVector:
				compareVectors[byte](t, rawVal, val, func(r interface{}) []byte {
					v, _ := r.(json.Number).Int64()
					return []byte{byte(uint64(v))}
				}, 1)
			case schemapb.DataType_Float16Vector:
				compareVectors[byte](t, rawVal, val, func(r interface{}) []byte {
					v, _ := r.(json.Number).Float64()
					return typeutil.Float32ToFloat16Bytes(float32(v))
				}, 2)
			case schemapb.DataType_BFloat16Vector:
				compareVectors[byte](t, rawVal, val, func(r interface{}) []byte {
					v, _ := r.(json.Number).Float64()
					return typeutil.Float32ToBFloat16Bytes(float32(v))
				}, 2)
			case schemapb.DataType_SparseFloatVector:
				sparse, _ := typeutil.CreateSparseFloatRowFromMap(rawVal.(map[string]interface{}))
				suite.Equal(sparse, val)

			case schemapb.DataType_Array:
				sf, _ := val.(*schemapb.ScalarField)
				switch field.GetElementType() {
				case schemapb.DataType_Bool:
					compareArrays[bool](t, rawVal, sf.GetBoolData().GetData(), func(r interface{}) bool {
						return r.(bool)
					})
				case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
					compareArrays[int32](t, rawVal, sf.GetIntData().GetData(), func(r interface{}) int32 {
						v, _ := r.(json.Number).Int64()
						return int32(v)
					})
				case schemapb.DataType_Int64:
					compareArrays[int64](t, rawVal, sf.GetLongData().GetData(), func(r interface{}) int64 {
						v, _ := r.(json.Number).Int64()
						return v
					})
				case schemapb.DataType_Float:
					compareArrays[float32](t, rawVal, sf.GetFloatData().GetData(), func(r interface{}) float32 {
						v, _ := r.(json.Number).Float64()
						return float32(v)
					})
				case schemapb.DataType_Double:
					compareArrays[float64](t, rawVal, sf.GetDoubleData().GetData(), func(r interface{}) float64 {
						v, _ := r.(json.Number).Float64()
						return v
					})
				case schemapb.DataType_VarChar:
					compareArrays[string](t, rawVal, sf.GetStringData().GetData(), func(r interface{}) string {
						v, _ := r.(string)
						return v
					})
				default:
					continue
				}
			case schemapb.DataType_Geometry:
				wkbValue, err := common.ConvertWKTToWKB(rawVal.(string))
				suite.NoError(err)
				suite.Equal(wkbValue, val)
			default:
				continue
			}
		}
	}

	if suite.hasDynamic {
		val, ok := row[9999]
		suite.True(ok)
		if !c.dontCheckDynamic {
			var dynamic interface{}
			err = json.Unmarshal(val.([]byte), &dynamic)
			suite.NoError(err)
			dy, ok := dynamic.(map[string]any)
			suite.True(ok)
			dummy, ok := dy["dynamic"]
			suite.True(ok)
			suite.Equal("dummy", dummy)
			_, ok = dy["x"]
			suite.True(ok)
		}
	} else {
		_, ok := row[9999]
		suite.False(ok)
	}
}

func (suite *RowParserSuite) setSchema(autoID bool, hasNullable bool, hasDynamic bool) {
	suite.autoID = autoID
	suite.hasNullable = hasNullable
	suite.hasDynamic = hasDynamic
}

func (suite *RowParserSuite) TestValid() {
	suite.setSchema(true, true, true)
	suite.runValid(&testCase{name: "A/N/D valid parse", content: suite.genAllTypesRowData("x", 2)})
	suite.runValid(&testCase{name: "A/N/D no $meta", content: suite.genAllTypesRowData("int32", 2, "x", "$meta"), dontCheckDynamic: true})
	suite.runValid(&testCase{name: "A/N/D no nullable field", content: suite.genAllTypesRowData("$meta", "{\"a\": 666}", "int32"), dontCheckDynamic: true})
	suite.runValid(&testCase{name: "A/N/D nullable field bool is nil", content: suite.genAllTypesRowData("bool", nil)})
	suite.runValid(&testCase{name: "A/N/D nullable field int8 is nil", content: suite.genAllTypesRowData("int8", nil)})
	suite.runValid(&testCase{name: "A/N/D nullable field int16 is nil", content: suite.genAllTypesRowData("int16", nil)})
	suite.runValid(&testCase{name: "A/N/D nullable field int32 is nil", content: suite.genAllTypesRowData("int32", nil)})
	suite.runValid(&testCase{name: "A/N/D nullable field int64 is nil", content: suite.genAllTypesRowData("int64", nil)})
	suite.runValid(&testCase{name: "A/N/D nullable field float is nil", content: suite.genAllTypesRowData("float", nil)})
	suite.runValid(&testCase{name: "A/N/D nullable field double is nil", content: suite.genAllTypesRowData("double", nil)})
	suite.runValid(&testCase{name: "A/N/D nullable field varchar is nil", content: suite.genAllTypesRowData("varchar", nil)})
	suite.runValid(&testCase{name: "A/N/D nullable field json is nil", content: suite.genAllTypesRowData("json", nil)})
	suite.runValid(&testCase{name: "A/N/D nullable field array_int8 is nil", content: suite.genAllTypesRowData("array_int8", nil)})
	suite.runValid(&testCase{name: "A/N/D nullable field float_vector is nil", content: suite.genAllTypesRowData("float_vector", nil)})
	suite.runValid(&testCase{name: "A/N/D nullable field bin_vector is nil", content: suite.genAllTypesRowData("bin_vector", nil)})
	suite.runValid(&testCase{name: "A/N/D nullable field sparse_vector is nil", content: suite.genAllTypesRowData("sparse_vector", nil)})
	suite.runValid(&testCase{name: "A/N/D nullable field f16_vector is nil", content: suite.genAllTypesRowData("f16_vector", nil)})
	suite.runValid(&testCase{name: "A/N/D nullable field bf16_vector is nil", content: suite.genAllTypesRowData("bf16_vector", nil)})
	suite.runValid(&testCase{name: "A/N/D nullable field int8_vector is nil", content: suite.genAllTypesRowData("int8_vector", nil)})

	suite.setSchema(false, true, true)
	suite.runValid(&testCase{name: "N/D valid parse", content: suite.genAllTypesRowData("x", 2)})
	suite.runValid(&testCase{name: "N/D no nullable field", content: suite.genAllTypesRowData("x", 2, "int32")})
	suite.runValid(&testCase{name: "N/D string JSON", content: suite.genAllTypesRowData("json", "{\"a\": 666}")})
	suite.runValid(&testCase{name: "N/D no default value field", content: suite.genAllTypesRowData("x", 2, "int64")})
	suite.runValid(&testCase{name: "N/D default value field is nil", content: suite.genAllTypesRowData("int64", nil)})

	suite.setSchema(false, false, true)
	suite.runValid(&testCase{name: "D valid parse", content: suite.genAllTypesRowData("json", "{\"a\": 666}")})

	suite.setSchema(false, false, false)
	suite.runValid(&testCase{name: "_ valid parse 1", content: suite.genAllTypesRowData("x", 2)})
	suite.runValid(&testCase{name: "_ valid parse 2", content: suite.genAllTypesRowData("x", 2, "function_sparse_vector")})
}

func (suite *RowParserSuite) TestNullableStructArrayNullRow() {
	suite.setSchema(true, true, true)
	schema := suite.createAllTypesSchema()
	structArray := schema.GetStructArrayFields()[0]
	structArray.Nullable = true
	for _, subField := range structArray.GetFields() {
		subField.Nullable = true
	}

	parser, err := NewRowParser(schema)
	suite.NoError(err)

	row, err := parser.Parse(map[string]any{
		structArray.GetName(): nil,
	})
	suite.NoError(err)
	for _, subField := range structArray.GetFields() {
		value, ok := row[subField.GetFieldID()]
		suite.True(ok)
		suite.Nil(value)
	}
}

func (suite *RowParserSuite) TestNonNullableStructArrayNullRow() {
	suite.setSchema(true, true, true)
	schema := suite.createAllTypesSchema()
	structArray := schema.GetStructArrayFields()[0]

	parser, err := NewRowParser(schema)
	suite.NoError(err)

	_, err = parser.Parse(map[string]any{
		structArray.GetName(): nil,
	})
	suite.Error(err)
}

func (suite *RowParserSuite) runParseError(c *testCase) {
	t := suite.T()
	t.Helper()
	t.Log(c.name)

	schema := suite.createAllTypesSchema()
	parser, err := NewRowParser(schema)
	suite.NoError(err)

	_, err = parser.Parse(c.content)
	suite.Error(err)
}

func (suite *RowParserSuite) TestParseError() {
	suite.setSchema(true, true, false)
	suite.runParseError(&testCase{name: "not a key-value map", content: "illegal"})
	suite.runParseError(&testCase{name: "auto-generated pk no need to provide", content: suite.genAllTypesRowData("id", 2)})

	genCases := func() []*testCase {
		return []*testCase{
			{name: "duplicate key for dynamic 1", content: suite.genAllTypesRowData("$meta", map[string]any{"x": 8})},
			{name: "duplicate key  or dynamic 2", content: suite.genAllTypesRowData("$meta", "{\"x\": 8}")},
			{name: "illegal JSON content for dynamic", content: suite.genAllTypesRowData("$meta", "{*&%%&$*(&}")},
			{name: "not a JSON for dynamic", content: suite.genAllTypesRowData("$meta", []int{})},
			{name: "exceeds max length varchar", content: suite.genAllTypesRowData("varchar", "aaaaaaaaaa")},
			{name: "exceeds max capacity", content: suite.genAllTypesRowData("array_int8", []int{1, 2, 3, 4, 5})},
			{name: "type error bool", content: suite.genAllTypesRowData("bool", 0.2)},
			{name: "type error int8", content: suite.genAllTypesRowData("int8", []int32{})},
			{name: "type error int16", content: suite.genAllTypesRowData("int16", []int32{})},
			{name: "type error int32", content: suite.genAllTypesRowData("int32", []int32{})},
			{name: "type error int64", content: suite.genAllTypesRowData("int64", []int32{})},
			{name: "type error float", content: suite.genAllTypesRowData("float", []int32{})},
			{name: "type error double", content: suite.genAllTypesRowData("double", []int32{})},
			{name: "type error varchar", content: suite.genAllTypesRowData("varchar", []int32{})},
			{name: "type error json", content: suite.genAllTypesRowData("json", []int32{})},
			{name: "type error array_int8", content: suite.genAllTypesRowData("array_int8", "illegal")},
			{name: "element type error array_bool", content: suite.genAllTypesRowData("array_bool", []string{"illegal"})},
			{name: "element type error array_int8", content: suite.genAllTypesRowData("array_int8", []string{"illegal"})},
			{name: "element type error array_int16", content: suite.genAllTypesRowData("array_int16", []string{"illegal"})},
			{name: "element type error array_int32", content: suite.genAllTypesRowData("array_int32", []string{"illegal"})},
			{name: "element type error array_int64", content: suite.genAllTypesRowData("array_int64", []string{"illegal"})},
			{name: "element type error array_float", content: suite.genAllTypesRowData("array_float", []string{"illegal"})},
			{name: "element type error array_double", content: suite.genAllTypesRowData("array_double", []string{"illegal"})},
			{name: "element type error array_varchar", content: suite.genAllTypesRowData("array_varchar", []bool{false})},
			{name: "exceeds max length array_varchar", content: suite.genAllTypesRowData("array_varchar", []string{"aaaaaaaaaa"})},
			{name: "element parse error bool", content: suite.genAllTypesRowData("array_int8", []any{json.Number("0.2")})},
			{name: "element parse error bool", content: suite.genAllTypesRowData("array_int16", []any{json.Number("0.2")})},
			{name: "element parse error bool", content: suite.genAllTypesRowData("array_int32", []any{json.Number("0.2")})},
			{name: "element parse error bool", content: suite.genAllTypesRowData("array_int64", []any{json.Number("0.2")})},
			{name: "illegal JSON content", content: suite.genAllTypesRowData("json", "{*&%%&$*(&}")},
			{name: "parse error int8", content: suite.genAllTypesRowData("int8", 0.2)},
			{name: "parse error int16", content: suite.genAllTypesRowData("int16", 0.2)},
			{name: "parse error int32", content: suite.genAllTypesRowData("int32", 0.2)},
			{name: "parse error int64", content: suite.genAllTypesRowData("int64", 0.2)},
			{name: "type error float_vector", content: suite.genAllTypesRowData("float_vector", "illegal")},
			{name: "element parse error float_vector", content: suite.genAllTypesRowData("float_vector", []any{false, true})},
			{name: "type error bin_vector", content: suite.genAllTypesRowData("bin_vector", "illegal")},
			{name: "element parse error bin_vector", content: suite.genAllTypesRowData("bin_vector", []any{true, false})},
			{name: "element range error bin_vector", content: suite.genAllTypesRowData("bin_vector", []any{json.Number("256"), json.Number("0")})},
			{name: "type error f16_vector", content: suite.genAllTypesRowData("f16_vector", "illegal")},
			{name: "element parse error f16_vector", content: suite.genAllTypesRowData("f16_vector", []any{true, false})},
			{name: "type error bf16_vector", content: suite.genAllTypesRowData("bf16_vector", "illegal")},
			{name: "element parse error bf16_vector", content: suite.genAllTypesRowData("bf16_vector", []any{true, false})},
			{name: "type error int8_vector", content: suite.genAllTypesRowData("int8_vector", "illegal")},
			{name: "element parse error int8_vector", content: suite.genAllTypesRowData("int8_vector", []any{true, false})},
			{name: "type error sparse_vector", content: suite.genAllTypesRowData("sparse_vector", "illegal")},
			{name: "dim error float_vector", content: suite.genAllTypesRowData("float_vector", []float32{0.1})},
			{name: "dim error bin_vector", content: suite.genAllTypesRowData("bin_vector", []any{json.Number("44")})},
			{name: "dim error f16_vector", content: suite.genAllTypesRowData("f16_vector", []any{json.Number("0.2")})},
			{name: "dim error bf16_vector", content: suite.genAllTypesRowData("bf16_vector", []any{json.Number("0.3")})},
			{name: "dim error int8_vector", content: suite.genAllTypesRowData("int8_vector", []any{json.Number("1")})},
			{name: "format error sparse_vector", content: suite.genAllTypesRowData("sparse_vector", map[string]any{"indices": []int64{}})},
			{name: "function output not allowed", content: suite.genAllTypesRowData("function_sparse_vector", map[string]float64{"1": 0.1, "2": 0.2})},
		}
	}

	suite.setSchema(true, true, true)
	for _, c := range genCases() {
		suite.runParseError(&testCase{name: "A/D " + c.name, content: c.content})
	}
	suite.setSchema(true, false, true)
	for _, c := range genCases() {
		suite.runParseError(&testCase{name: "A/D " + c.name, content: c.content})
	}
	suite.setSchema(false, true, false)
	for _, c := range genCases() {
		// dynamic is disabled, no need to check dynamic field
		if strings.Contains(c.name, "dynamic") {
			continue
		}
		suite.runParseError(&testCase{name: "_ " + c.name, content: c.content})
	}
}

func TestParseStructArrayArrayOfVector_NonFloatElementTypes(t *testing.T) {
	makeSchema := func(elementType schemapb.DataType, dim string) *schemapb.CollectionSchema {
		return &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      1,
					Name:         "id",
					IsPrimaryKey: true,
					DataType:     schemapb.DataType_Int64,
				},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					FieldID: 200,
					Name:    "struct_array",
					Fields: []*schemapb.FieldSchema{
						{
							FieldID:     201,
							Name:        "struct_array[vec]",
							DataType:    schemapb.DataType_ArrayOfVector,
							ElementType: elementType,
							TypeParams: []*commonpb.KeyValuePair{
								{Key: common.DimKey, Value: dim},
								{Key: common.MaxCapacityKey, Value: "4"},
							},
						},
					},
				},
			},
		}
	}
	makeStructRows := func(vectors ...[]any) []any {
		rows := make([]any, 0, len(vectors))
		for _, vector := range vectors {
			rows = append(rows, map[string]any{"vec": vector})
		}
		return rows
	}

	tests := []struct {
		name        string
		elementType schemapb.DataType
		dim         string
		rows        []any
		verify      func(*schemapb.VectorField)
	}{
		{
			name:        "binary",
			elementType: schemapb.DataType_BinaryVector,
			dim:         "16",
			rows: makeStructRows(
				[]any{json.Number("3"), json.Number("11")},
				[]any{json.Number("5"), json.Number("7")},
			),
			verify: func(field *schemapb.VectorField) {
				assert.Equal(t, []byte{3, 11, 5, 7}, field.GetBinaryVector())
			},
		},
		{
			name:        "float16",
			elementType: schemapb.DataType_Float16Vector,
			dim:         "2",
			rows: makeStructRows(
				[]any{json.Number("0.25"), json.Number("0.5")},
				[]any{json.Number("0.75"), json.Number("1.0")},
			),
			verify: func(field *schemapb.VectorField) {
				expected := append(typeutil.Float32ToFloat16Bytes(0.25), typeutil.Float32ToFloat16Bytes(0.5)...)
				expected = append(expected, typeutil.Float32ToFloat16Bytes(0.75)...)
				expected = append(expected, typeutil.Float32ToFloat16Bytes(1.0)...)
				assert.Equal(t, expected, field.GetFloat16Vector())
			},
		},
		{
			name:        "bfloat16",
			elementType: schemapb.DataType_BFloat16Vector,
			dim:         "2",
			rows: makeStructRows(
				[]any{json.Number("0.25"), json.Number("0.5")},
				[]any{json.Number("0.75"), json.Number("1.0")},
			),
			verify: func(field *schemapb.VectorField) {
				expected := append(typeutil.Float32ToBFloat16Bytes(0.25), typeutil.Float32ToBFloat16Bytes(0.5)...)
				expected = append(expected, typeutil.Float32ToBFloat16Bytes(0.75)...)
				expected = append(expected, typeutil.Float32ToBFloat16Bytes(1.0)...)
				assert.Equal(t, expected, field.GetBfloat16Vector())
			},
		},
		{
			name:        "int8",
			elementType: schemapb.DataType_Int8Vector,
			dim:         "2",
			rows: makeStructRows(
				[]any{json.Number("1"), json.Number("-2")},
				[]any{json.Number("3"), json.Number("-4")},
			),
			verify: func(field *schemapb.VectorField) {
				assert.Equal(t, typeutil.Int8ArrayToBytes([]int8{1, -2, 3, -4}), field.GetInt8Vector())
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parser, err := NewRowParser(makeSchema(tt.elementType, tt.dim))
			assert.NoError(t, err)

			row, err := parser.Parse(map[string]any{
				"id":           json.Number("1"),
				"struct_array": tt.rows,
			})
			assert.NoError(t, err)
			vectorField, ok := row[201].(*schemapb.VectorField)
			assert.True(t, ok)
			assert.Equal(t, tt.dim, strconv.FormatInt(vectorField.GetDim(), 10))
			tt.verify(vectorField)
		})
	}
}

func TestJsonRowParser(t *testing.T) {
	suite.Run(t, new(RowParserSuite))
}

func TestParseTextFieldValue(t *testing.T) {
	// TEXT fields should be parsed as strings without maxLength validation.
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "pk",
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_Int64,
				AutoID:       true,
			},
			{
				FieldID:  101,
				Name:     "text_field",
				DataType: schemapb.DataType_Text,
				// no TypeParams — TEXT has no max_length
			},
		},
	}

	parser, err := NewRowParser(schema)
	assert.NoError(t, err)

	// Parse a row with a TEXT value (including very long text)
	longText := strings.Repeat("hello world ", 1000) // ~12000 chars, no maxLength check
	row := map[string]any{
		"text_field": longText,
	}
	rowData, err := json.Marshal(row)
	assert.NoError(t, err)

	var rawRow any
	err = json.Unmarshal(rowData, &rawRow)
	assert.NoError(t, err)

	result, err := parser.Parse(rawRow)
	assert.NoError(t, err)
	assert.NotNil(t, result)

	// Verify TEXT field value is correctly parsed
	val, ok := result[int64(101)]
	assert.True(t, ok)
	assert.Equal(t, longText, val)
}

// elementNullStructSchema has a struct with a legacy Int64, an element-nullable
// Double, a nested Array<Array<Int64>> with nullable inner arrays and leaves,
// and an element-nullable FloatVector sub-field.
func elementNullStructSchema() *schemapb.CollectionSchema {
	leaf := &schemapb.TypeSchema{Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64}, Nullable: true}
	inner := &schemapb.TypeSchema{
		Kind:       &schemapb.TypeSchema_ArrayElement{ArrayElement: leaf},
		Nullable:   true,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "4"}},
	}
	return &schemapb.CollectionSchema{
		EnableDynamicField: true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 9999, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 200,
			Name:    "clips",
			Fields: []*schemapb.FieldSchema{
				{
					FieldID: 201, Name: "clips[id]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "4"}},
				},
				{
					FieldID: 202, Name: "clips[score]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Double,
					ElementNullable: true,
					TypeParams:      []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "4"}},
				},
				{
					FieldID: 203, Name: "clips[tags]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array,
					ElementNullable: true,
					TypeSchema: &schemapb.TypeSchema{
						Kind:       &schemapb.TypeSchema_ArrayElement{ArrayElement: inner},
						TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "4"}},
					},
				},
				{
					FieldID: 204, Name: "clips[emb]", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector,
					ElementNullable: true,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.DimKey, Value: "2"},
						{Key: common.MaxCapacityKey, Value: "4"},
					},
				},
			},
		}},
	}
}

func decodeJSONRow(t *testing.T, raw string) any {
	var row any
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	assert.NoError(t, dec.Decode(&row))
	return row
}

func TestParseStructArrayElementNull(t *testing.T) {
	parser, err := NewRowParser(elementNullStructSchema())
	assert.NoError(t, err)

	// A nested sub-field holds one inner array per element. The third element
	// omits the element-nullable score and tags and carries a key that is not a
	// sub-field.
	row, err := parser.Parse(decodeJSONRow(t, `{"pk": 1, "clips": [`+
		`{"id": 1, "score": null, "tags": [1, null], "emb": null},`+
		`{"id": 2, "score": 0.5, "tags": null, "emb": [0.1, 0.2]},`+
		`{"id": 3, "emb": null, "dropped": "x"}]}`))
	assert.NoError(t, err)
	// The ignored key is collected for the once-per-file warning.
	assert.Equal(t, []string{"dropped"}, parser.IgnoredStructKeys().Keys("clips"))

	id := row[201].(*schemapb.ScalarField)
	assert.Equal(t, []int64{1, 2, 3}, id.GetLongData().GetData())
	assert.Nil(t, typeutil.GetArrayElementValidData(id))

	score := row[202].(*schemapb.ScalarField)
	assert.Equal(t, []float64{0, 0.5, 0}, score.GetDoubleData().GetData())
	assert.Equal(t, []bool{false, true, false}, typeutil.GetArrayElementValidData(score))

	tags := row[203].(*schemapb.ScalarField)
	assert.Equal(t, schemapb.DataType_Int64, tags.GetArrayData().GetElementType())
	assert.Equal(t, []bool{true, false, false}, typeutil.GetArrayElementValidData(tags))
	children := tags.GetArrayData().GetData()
	assert.Len(t, children, 3)
	assert.Equal(t, []int64{1, 0}, children[0].GetLongData().GetData())
	assert.Equal(t, []bool{true, false}, typeutil.GetArrayElementValidData(children[0]))
	for _, child := range children[1:] {
		// A null inner array is a typed empty leaf without valid_data.
		assert.NotNil(t, child.GetLongData())
		assert.Empty(t, child.GetLongData().GetData())
		assert.Nil(t, typeutil.GetArrayElementValidData(child))
	}

	emb := row[204].(*schemapb.VectorField)
	assert.Equal(t, int64(2), emb.GetDim())
	assert.Equal(t, []float32{0.1, 0.2}, emb.GetFloatVector().GetData())
	assert.Equal(t, []bool{false, true, false}, typeutil.GetVectorArrayElementValidData(emb))

	// Keys inside struct elements never reach the dynamic field.
	var dynamic map[string]any
	assert.NoError(t, json.Unmarshal(row[9999].([]byte), &dynamic))
	assert.Empty(t, dynamic)
}

func TestParseStructArrayElementNullErrors(t *testing.T) {
	parser, err := NewRowParser(elementNullStructSchema())
	assert.NoError(t, err)

	cases := []struct {
		name     string
		raw      string
		contains string
	}{
		{
			name:     "missing non-element-nullable sub-field",
			raw:      `{"pk": 1, "clips": [{"score": 1.0}]}`,
			contains: "sub-field 'id' of struct field 'clips' is missing from element 0",
		},
		{
			name:     "null at a non-element-nullable sub-field",
			raw:      `{"pk": 1, "clips": [{"id": null}]}`,
			contains: "element 0 is null, but the sub-field is not element-nullable",
		},
		{
			name:     "null struct element",
			raw:      `{"pk": 1, "clips": [{"id": 1}, null]}`,
			contains: "a struct element cannot be null",
		},
		{
			name:     "struct value is not a list",
			raw:      `{"pk": 1, "clips": {"id": 1}}`,
			contains: "should be a list of element objects",
		},
		{
			name:     "nested inner array is not a list",
			raw:      `{"pk": 1, "clips": [{"id": 1, "tags": 3}]}`,
			contains: "element 0 should be an array",
		},
		{
			name:     "flat sub-field key",
			raw:      `{"pk": 1, "clips[id]": [1]}`,
			contains: "flat sub-field 'clips[id]' is not supported",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := parser.Parse(decodeJSONRow(t, c.raw))
			assert.Error(t, err)
			assert.ErrorIs(t, err, merr.ErrImportFailed)
			assert.Contains(t, err.Error(), c.contains)
		})
	}

	// A missing struct of a non-nullable struct field is still an error.
	_, err = parser.Parse(decodeJSONRow(t, `{"pk": 1}`))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "is missed")
}

func TestParseStructArrayEmptyList(t *testing.T) {
	parser, err := NewRowParser(elementNullStructSchema())
	assert.NoError(t, err)

	row, err := parser.Parse(decodeJSONRow(t, `{"pk": 1, "clips": []}`))
	assert.NoError(t, err)
	assert.Empty(t, row[201].(*schemapb.ScalarField).GetLongData().GetData())
	assert.Empty(t, typeutil.GetArrayElementValidData(row[202].(*schemapb.ScalarField)))
	assert.Empty(t, row[203].(*schemapb.ScalarField).GetArrayData().GetData())
	assert.Empty(t, typeutil.GetVectorArrayElementValidData(row[204].(*schemapb.VectorField)))
}

func TestTypedFloatingNonFiniteImport(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 2, Name: "f", DataType: schemapb.DataType_Float},
			{FieldID: 3, Name: "d", DataType: schemapb.DataType_Double},
			{
				FieldID: 4, Name: "af", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float,
				TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "8"}},
			},
			{
				FieldID: 5, Name: "ad", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Double,
				TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "8"}},
			},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 100, Name: "objects",
			Fields: []*schemapb.FieldSchema{{
				FieldID: 101, Name: "objects[score]",
				DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float,
				TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "8"}},
			}},
		}},
	}
	parser, err := NewRowParser(schema)
	require.NoError(t, err)
	var input map[string]any
	reader := json.NewDecoder(strings.NewReader(`{"id":1,"f":"NaN","d":"Infinity","af":["NaN","Infinity","-Infinity"],"ad":["NaN","Infinity","-Infinity"],"objects":[{"score":"NaN"},{"score":"Infinity"},{"score":"-Infinity"}]}`))
	reader.UseNumber()
	require.NoError(t, reader.Decode(&input))
	row, err := parser.Parse(input)
	require.NoError(t, err)
	require.True(t, math.IsNaN(float64(row[2].(float32))))
	require.True(t, math.IsInf(row[3].(float64), 1))
	for _, id := range []int64{4, 5, 101} {
		scalar := row[id].(*schemapb.ScalarField)
		values := scalar.GetDoubleData().GetData()
		if id != 5 {
			values = nil
			for _, value := range scalar.GetFloatData().GetData() {
				values = append(values, float64(value))
			}
		}
		require.Len(t, values, 3)
		assert.True(t, math.IsNaN(values[0]))
		assert.True(t, math.IsInf(values[1], 1))
		assert.True(t, math.IsInf(values[2], -1))
	}
}
