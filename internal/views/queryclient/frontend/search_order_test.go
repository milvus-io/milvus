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

package frontend

import (
	"context"
	"testing"

	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/searchagg"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type SearchOrderSuite struct{ suite.Suite }

func TestSearchOrder(t *testing.T) { suite.Run(t, new(SearchOrderSuite)) }
func (s *SearchOrderSuite) TestRoundAggHitScores() {
	// Aggregation searches bypass endOperator, so hit scores are rounded at the
	// aggregate operator's terminal step. Covers nested sub-aggregation buckets.
	buckets := []*searchagg.AggBucketResult{
		{
			Hits: []*searchagg.HitResult{{Score: 0.49}, {Score: 0.36}},
			SubAggBuckets: []*searchagg.AggBucketResult{
				{Hits: []*searchagg.HitResult{{Score: 0.51}, nil}},
			},
		},
		nil,
	}

	roundAggHitScores(buckets, 0)

	s.Equal(float32(0), buckets[0].Hits[0].Score)
	s.Equal(float32(0), buckets[0].Hits[1].Score)
	s.Equal(float32(1), buckets[0].SubAggBuckets[0].Hits[0].Score)
}

func (s *SearchOrderSuite) TestRoundAggHitScoresDisabled() {
	buckets := []*searchagg.AggBucketResult{
		{Hits: []*searchagg.HitResult{{Score: 0.49}, {Score: 0.36}}},
	}

	roundAggHitScores(buckets, -1)

	s.Equal(float32(0.49), buckets[0].Hits[0].Score)
	s.Equal(float32(0.36), buckets[0].Hits[1].Score)
}

func (s *SearchOrderSuite) TestParseOrderByFields() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "id", DataType: schemapb.DataType_Int64},
			{Name: "score", DataType: schemapb.DataType_Float},
			{Name: "name", DataType: schemapb.DataType_VarChar},
			{Name: "active", DataType: schemapb.DataType_Bool},
			{Name: "vector", DataType: schemapb.DataType_FloatVector},
		},
	}

	// Test empty order_by_fields
	params := []*commonpb.KeyValuePair{}
	result, err := parseOrderByFields(params, schema)
	s.NoError(err)
	s.Nil(result)

	// Test single field ascending (default)
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("score", result[0].FieldName)
	s.True(result[0].Ascending)
	s.False(result[0].NullsFirst)

	// Test single field with explicit asc
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:asc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("score", result[0].FieldName)
	s.True(result[0].Ascending)
	s.False(result[0].NullsFirst)

	// Test single field descending
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:desc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("score", result[0].FieldName)
	s.False(result[0].Ascending)
	s.True(result[0].NullsFirst)

	// Test explicit null ordering
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:asc:nulls_first"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.True(result[0].Ascending)
	s.True(result[0].NullsFirst)

	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:desc:nulls_last"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.False(result[0].Ascending)
	s.False(result[0].NullsFirst)

	// Test multiple fields
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:desc,name:asc,id"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 3)
	s.Equal("score", result[0].FieldName)
	s.False(result[0].Ascending)
	s.True(result[0].NullsFirst)
	s.Equal("name", result[1].FieldName)
	s.True(result[1].Ascending)
	s.False(result[1].NullsFirst)
	s.Equal("id", result[2].FieldName)
	s.True(result[2].Ascending)
	s.False(result[2].NullsFirst)

	// Test invalid direction
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:invalid"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "invalid order direction")

	// Test invalid null ordering
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:asc:nulls_middle"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "invalid null ordering 'nulls_middle', expected 'nulls_first' or 'nulls_last'")

	// Test non-existent field
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "nonexistent"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "does not exist")

	// Test unsortable type (vector)
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "vector"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "unsortable type")

	// Test empty field name
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: ":asc"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "empty field name")
}

func (s *SearchOrderSuite) TestParseOrderByFieldsEdgeCases() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "id", DataType: schemapb.DataType_Int64},
			{Name: "score", DataType: schemapb.DataType_Float},
			{Name: "name", DataType: schemapb.DataType_VarChar},
		},
	}

	// Test whitespace handling - spaces around field name
	params := []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "  score  "}}
	result, err := parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("score", result[0].FieldName)

	// Test whitespace handling - spaces around colon
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score : desc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("score", result[0].FieldName)
	s.False(result[0].Ascending)

	// Test whitespace handling - spaces around comma
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:desc , name:asc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 2)
	s.Equal("score", result[0].FieldName)
	s.Equal("name", result[1].FieldName)

	// Test case insensitivity - uppercase ASC
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:ASC"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.True(result[0].Ascending)

	// Test case insensitivity - uppercase DESC
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:DESC"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.False(result[0].Ascending)

	// Test case insensitivity - mixed case
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:Desc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.False(result[0].Ascending)

	// Test "ascending" keyword
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:ascending"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.True(result[0].Ascending)

	// Test "descending" keyword
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:descending"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.False(result[0].Ascending)

	// Test empty string value
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: ""}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Nil(result)

	// Test trailing comma - should skip empty part
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:asc,"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("score", result[0].FieldName)

	// Test leading comma - should skip empty part
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: ",score:asc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("score", result[0].FieldName)

	// Test multiple commas - should skip empty parts
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:asc,,name:desc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 2)

	// Test only commas - should return nil
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: ",,,"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Nil(result)

	// Test key not present - should return nil
	params = []*commonpb.KeyValuePair{{Key: "other_key", Value: "score:asc"}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Nil(result)

	// Test all supported sortable types
	schemaAllTypes := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "f_bool", DataType: schemapb.DataType_Bool},
			{Name: "f_int8", DataType: schemapb.DataType_Int8},
			{Name: "f_int16", DataType: schemapb.DataType_Int16},
			{Name: "f_int32", DataType: schemapb.DataType_Int32},
			{Name: "f_int64", DataType: schemapb.DataType_Int64},
			{Name: "f_float", DataType: schemapb.DataType_Float},
			{Name: "f_double", DataType: schemapb.DataType_Double},
			{Name: "f_string", DataType: schemapb.DataType_String},
			{Name: "f_varchar", DataType: schemapb.DataType_VarChar},
		},
	}

	// All these should be valid
	for _, fieldName := range []string{"f_bool", "f_int8", "f_int16", "f_int32", "f_int64", "f_float", "f_double", "f_string", "f_varchar"} {
		params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: fieldName}}
		result, err = parseOrderByFields(params, schemaAllTypes)
		s.NoError(err, "field %s should be sortable", fieldName)
		s.Len(result, 1)
		s.Equal(fieldName, result[0].FieldName)
	}

	// Test unsortable types
	// Note: JSON without path syntax is not directly sortable; use path syntax like field["key"] instead
	schemaUnsortable := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "f_float_vector", DataType: schemapb.DataType_FloatVector},
			{Name: "f_binary_vector", DataType: schemapb.DataType_BinaryVector},
			{Name: "f_array", DataType: schemapb.DataType_Array},
			{Name: "f_json", DataType: schemapb.DataType_JSON},
		},
	}

	for _, fieldName := range []string{"f_float_vector", "f_binary_vector", "f_array", "f_json"} {
		params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: fieldName}}
		_, err = parseOrderByFields(params, schemaUnsortable)
		s.Error(err, "field %s should not be sortable", fieldName)
		s.Contains(err.Error(), "unsortable type")
	}
}

func (s *SearchOrderSuite) TestIsSortableFieldType() {
	// Sortable types
	s.True(isSortableFieldType(schemapb.DataType_Bool))
	s.True(isSortableFieldType(schemapb.DataType_Int8))
	s.True(isSortableFieldType(schemapb.DataType_Int16))
	s.True(isSortableFieldType(schemapb.DataType_Int32))
	s.True(isSortableFieldType(schemapb.DataType_Int64))
	s.True(isSortableFieldType(schemapb.DataType_Float))
	s.True(isSortableFieldType(schemapb.DataType_Double))
	s.True(isSortableFieldType(schemapb.DataType_String))
	s.True(isSortableFieldType(schemapb.DataType_VarChar))

	// Non-sortable types
	// Note: JSON type requires path syntax (e.g., field["key"]) for sorting
	s.False(isSortableFieldType(schemapb.DataType_JSON))
	s.False(isSortableFieldType(schemapb.DataType_FloatVector))
	s.False(isSortableFieldType(schemapb.DataType_BinaryVector))
	s.False(isSortableFieldType(schemapb.DataType_Array))
}

func (s *SearchOrderSuite) TestCompareFieldDataAt() {
	// Helper to call compareFieldDataAt and assert no error
	mustCompare := func(field *schemapb.FieldData, i, j int) int {
		cmp, err := compareFieldDataAt(field, i, j, true)
		s.NoError(err)
		return cmp
	}

	// Test Int64 comparison
	int64Field := &schemapb.FieldData{
		Type:      schemapb.DataType_Int64,
		FieldName: "int64_field",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: []int64{10, 20, 15}},
				},
			},
		},
	}
	s.Equal(-1, mustCompare(int64Field, 0, 1)) // 10 < 20
	s.Equal(1, mustCompare(int64Field, 1, 0))  // 20 > 10
	s.Equal(0, mustCompare(int64Field, 0, 0))  // 10 == 10

	// Test Float comparison
	floatField := &schemapb.FieldData{
		Type:      schemapb.DataType_Float,
		FieldName: "float_field",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_FloatData{
					FloatData: &schemapb.FloatArray{Data: []float32{1.5, 2.5, 1.5}},
				},
			},
		},
	}
	s.Equal(-1, mustCompare(floatField, 0, 1)) // 1.5 < 2.5
	s.Equal(1, mustCompare(floatField, 1, 0))  // 2.5 > 1.5
	s.Equal(0, mustCompare(floatField, 0, 2))  // 1.5 == 1.5

	// Test String comparison
	stringField := &schemapb.FieldData{
		Type:      schemapb.DataType_VarChar,
		FieldName: "string_field",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_StringData{
					StringData: &schemapb.StringArray{Data: []string{"apple", "banana", "apple"}},
				},
			},
		},
	}
	s.Equal(-1, mustCompare(stringField, 0, 1)) // "apple" < "banana"
	s.Equal(1, mustCompare(stringField, 1, 0))  // "banana" > "apple"
	s.Equal(0, mustCompare(stringField, 0, 2))  // "apple" == "apple"

	// Test Bool comparison (false < true)
	boolField := &schemapb.FieldData{
		Type:      schemapb.DataType_Bool,
		FieldName: "bool_field",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_BoolData{
					BoolData: &schemapb.BoolArray{Data: []bool{false, true, false}},
				},
			},
		},
	}
	s.Equal(-1, mustCompare(boolField, 0, 1)) // false < true
	s.Equal(1, mustCompare(boolField, 1, 0))  // true > false
	s.Equal(0, mustCompare(boolField, 0, 2))  // false == false
}

func (s *SearchOrderSuite) TestCompareFieldDataAtWithNulls() {
	// Helper to call compareFieldDataAt and assert no error
	mustCompare := func(field *schemapb.FieldData, i, j int) int {
		cmp, err := compareFieldDataAt(field, i, j, true)
		s.NoError(err)
		return cmp
	}

	// Test with ValidData (nullable field)
	nullableField := &schemapb.FieldData{
		Type:      schemapb.DataType_Int64,
		FieldName: "nullable_field",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{true, false, true}, // index 1 is null
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: []int64{10, 20, 30}},
				},
			},
		},
	}

	// NULLS FIRST
	s.Equal(-1, mustCompare(nullableField, 1, 0)) // null < 10
	s.Equal(1, mustCompare(nullableField, 0, 1))  // 10 > null

	cmp, err := compareFieldDataAt(nullableField, 1, 0, false)
	s.NoError(err)
	s.Equal(1, cmp) // NULLS LAST: null > 10
	cmp, err = compareFieldDataAt(nullableField, 0, 1, false)
	s.NoError(err)
	s.Equal(-1, cmp) // NULLS LAST: 10 < null

	// null vs null: equal
	nullableField2 := &schemapb.FieldData{
		Type:      schemapb.DataType_Int64,
		FieldName: "nullable_field2",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{false, false, true}, // index 0 and 1 are null
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: []int64{10, 20, 30}},
				},
			},
		},
	}
	s.Equal(0, mustCompare(nullableField2, 0, 1)) // null == null

	// non-null vs non-null: normal comparison
	s.Equal(-1, mustCompare(nullableField, 0, 2)) // 10 < 30
}

func (s *SearchOrderSuite) TestIsSameGroupByValue() {
	// Test Int64
	int64Field := &schemapb.FieldData{
		Type: schemapb.DataType_Int64,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: []int64{1, 1, 2, 2, 3}},
				},
			},
		},
	}
	s.True(isSameGroupByValue(int64Field, 0, 1))  // 1 == 1
	s.False(isSameGroupByValue(int64Field, 1, 2)) // 1 != 2
	s.True(isSameGroupByValue(int64Field, 2, 3))  // 2 == 2

	// Test String
	stringField := &schemapb.FieldData{
		Type: schemapb.DataType_VarChar,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_StringData{
					StringData: &schemapb.StringArray{Data: []string{"a", "a", "b"}},
				},
			},
		},
	}
	s.True(isSameGroupByValue(stringField, 0, 1))  // "a" == "a"
	s.False(isSameGroupByValue(stringField, 1, 2)) // "a" != "b"

	// Test Bool
	boolField := &schemapb.FieldData{
		Type: schemapb.DataType_Bool,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_BoolData{
					BoolData: &schemapb.BoolArray{Data: []bool{true, true, false}},
				},
			},
		},
	}
	s.True(isSameGroupByValue(boolField, 0, 1))  // true == true
	s.False(isSameGroupByValue(boolField, 1, 2)) // true != false
}

func (s *SearchOrderSuite) TestOrderByOperator() {
	// Create test search result
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7, 0.6},
			Topks:  []int64{4}, // nq=1, 4 results
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "price",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{30, 10, 40, 20}},
							},
						},
					},
				},
			},
		},
	}

	// Test ascending sort by price
	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "price", Ascending: true},
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// After ascending sort by price: 10, 20, 30, 40
	// Original order: 30(id=1), 10(id=2), 40(id=3), 20(id=4)
	// Sorted order: 10(id=2), 20(id=4), 30(id=1), 40(id=3)
	expectedIds := []int64{2, 4, 1, 3}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetIntId().Data)

	expectedPrices := []int64{10, 20, 30, 40}
	actualPrices := sortedResult.Results.FieldsData[0].GetScalars().GetLongData().Data
	s.Equal(expectedPrices, actualPrices)
}

func (s *SearchOrderSuite) TestOrderByOperatorAppliesOffsetAfterOrderBy() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}},
				},
			},
			Scores:         []float32{0.9, 0.8, 0.7, 0.6},
			Distances:      []float32{9, 8, 7, 6},
			Recalls:        []float32{90, 80, 70, 60},
			ElementIndices: &schemapb.LongArray{Data: []int64{10, 20, 30, 40}},
			TopK:           4,
			Topks:          []int64{4},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "price",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{30, 10, 20, 40}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields:  []OrderByField{{FieldName: "price", Ascending: true}},
		groupByFieldId: -1,
		limit:          2,
		offset:         1,
	}
	outputs, err := op.run(context.Background(), result)

	s.NoError(err)
	sliced := outputs.GetResults()
	s.Equal([]int64{3, 1}, sliced.GetIds().GetIntId().GetData())
	s.Equal([]float32{0.7, 0.9}, sliced.GetScores())
	s.Equal([]float32{7, 9}, sliced.GetDistances())
	s.Equal([]float32{70, 90}, sliced.GetRecalls())
	s.Equal([]int64{30, 10}, sliced.GetElementIndices().GetData())
	s.Equal([]int64{20, 30}, sliced.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	s.Equal([]int64{2}, sliced.GetTopks())
	s.Equal(int64(2), sliced.GetTopK())
}

func (s *SearchOrderSuite) TestOrderByOperatorSlicesStringIDsAndNonNullableVectorAfterOrderBy() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_StrId{
					StrId: &schemapb.StringArray{Data: []string{"a", "b", "c", "d"}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7, 0.6},
			TopK:   4,
			Topks:  []int64{4},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "price",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{30, 10, 20, 40}},
							},
						},
					},
				},
				{
					Type:      schemapb.DataType_FloatVector,
					FieldName: "vec",
					Field: &schemapb.FieldData_Vectors{
						Vectors: &schemapb.VectorField{
							Dim: 2,
							Data: &schemapb.VectorField_FloatVector{
								FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4, 5, 6, 7, 8}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields:  []OrderByField{{FieldName: "price", Ascending: true}},
		groupByFieldId: -1,
		limit:          2,
		offset:         1,
	}
	outputs, err := op.run(context.Background(), result)

	s.NoError(err)
	sliced := outputs.GetResults()
	s.Equal([]string{"c", "a"}, sliced.GetIds().GetStrId().GetData())
	s.Equal([]float32{0.7, 0.9}, sliced.GetScores())
	s.Equal([]int64{20, 30}, sliced.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	s.Equal([]float32{5, 6, 1, 2}, sliced.GetFieldsData()[1].GetVectors().GetFloatVector().GetData())
	s.Equal([]int64{2}, sliced.GetTopks())
	s.Equal(int64(2), sliced.GetTopK())
}

func (s *SearchOrderSuite) TestOrderByOperatorAppliesGroupOffsetAfterOrderBy() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5, 6}},
				},
			},
			Scores: []float32{0.9, 0.85, 0.8, 0.75, 0.7, 0.65},
			TopK:   6,
			Topks:  []int64{6},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "price",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{30, 25, 10, 20, 15, 18}},
							},
						},
					},
				},
			},
			GroupByFieldValues: []*schemapb.FieldData{
				{
					Type: schemapb.DataType_VarChar,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_StringData{
								StringData: &schemapb.StringArray{Data: []string{"A", "A", "B", "C", "C", "C"}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields:  []OrderByField{{FieldName: "price", Ascending: true}},
		groupByFieldId: 100,
		groupSize:      3,
		limit:          1,
		offset:         1,
	}
	outputs, err := op.run(context.Background(), result)

	s.NoError(err)
	sliced := outputs.GetResults()
	s.Equal([]int64{4, 5, 6}, sliced.GetIds().GetIntId().GetData())
	s.Equal([]float32{0.75, 0.7, 0.65}, sliced.GetScores())
	s.Equal([]int64{20, 15, 18}, sliced.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	s.Equal([]string{"C", "C", "C"}, sliced.GetGroupByFieldValues()[0].GetScalars().GetStringData().GetData())
	s.Nil(sliced.GetGroupByFieldValue())
	s.Equal([]int64{3}, sliced.GetTopks())
	s.Equal(int64(3), sliced.GetTopK())
}

func (s *SearchOrderSuite) TestOrderByOperatorReordersNullableVectorCompactOutput() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7},
			Topks:  []int64{3},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "price",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{30, 10, 20}},
							},
						},
					},
				},
				{
					Type:      schemapb.DataType_FloatVector,
					FieldName: "nullable_float_vec",
					Field: &schemapb.FieldData_Vectors{
						Vectors: &schemapb.VectorField{
							ValidData: []bool{true, false, true},
							Dim:       2,
							Data: &schemapb.VectorField_FloatVector{
								FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 5, 6}},
							},
						},
					},
				},
				{
					Type:      schemapb.DataType_SparseFloatVector,
					FieldName: "nullable_sparse_vec",
					Field: &schemapb.FieldData_Vectors{
						Vectors: &schemapb.VectorField{
							ValidData: []bool{true, false, true},
							Dim:       3,
							Data: &schemapb.VectorField_SparseFloatVector{
								SparseFloatVector: &schemapb.SparseFloatArray{
									Dim:      3,
									Contents: [][]byte{{0x01}, {0x03}},
								},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "price", Ascending: true},
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	s.Equal([]int64{2, 3, 1}, sortedResult.Results.Ids.GetIntId().Data)
	s.Equal([]int64{10, 20, 30}, sortedResult.Results.FieldsData[0].GetScalars().GetLongData().Data)
	s.Equal([]bool{false, true, true}, typeutil.GetFieldDataValidData(sortedResult.Results.FieldsData[1]))
	s.Equal([]float32{5, 6, 1, 2}, sortedResult.Results.FieldsData[1].GetVectors().GetFloatVector().GetData())
	s.Equal([]bool{false, true, true}, typeutil.GetFieldDataValidData(sortedResult.Results.FieldsData[2]))
	s.Equal([][]byte{{0x03}, {0x01}}, sortedResult.Results.FieldsData[2].GetVectors().GetSparseFloatVector().GetContents())
}

func (s *SearchOrderSuite) TestOrderByOperatorMultipleQueries() {
	// Create test search result with nq=2, topk=3 each
	// Query 1: ids [1,2,3] with prices [30,10,20] -> sorted: [2,3,1] with prices [10,20,30]
	// Query 2: ids [4,5,6] with prices [60,40,50] -> sorted: [5,6,4] with prices [40,50,60]
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5, 6}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7, 0.6, 0.5, 0.4},
			Topks:  []int64{3, 3}, // nq=2, each query has 3 results
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "price",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{30, 10, 20, 60, 40, 50}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "price", Ascending: true},
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// Each query should be sorted independently
	// Query 1: [10,20,30] -> ids [2,3,1]
	// Query 2: [40,50,60] -> ids [5,6,4]
	expectedIds := []int64{2, 3, 1, 5, 6, 4}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetIntId().Data)

	expectedPrices := []int64{10, 20, 30, 40, 50, 60}
	actualPrices := sortedResult.Results.FieldsData[0].GetScalars().GetLongData().Data
	s.Equal(expectedPrices, actualPrices)

	// Verify Topks unchanged
	s.Equal([]int64{3, 3}, sortedResult.Results.Topks)
}

func (s *SearchOrderSuite) TestOrderByOperatorMultipleQueriesWithGroupBy() {
	// nq=2, each query has 2 groups with 2 results each
	// Query 1: group A [ids 1,2], group B [ids 3,4] with prices [20,25,10,15]
	//   -> After sort by first row price: group B (10) comes before group A (20)
	//   -> Result: [3,4,1,2] with prices [10,15,20,25]
	// Query 2: group C [ids 5,6], group D [ids 7,8] with prices [50,55,30,35]
	//   -> After sort by first row price: group D (30) comes before group C (50)
	//   -> Result: [7,8,5,6] with prices [30,35,50,55]
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5, 6, 7, 8}},
				},
			},
			Scores: []float32{0.9, 0.85, 0.8, 0.75, 0.7, 0.65, 0.6, 0.55},
			Topks:  []int64{4, 4}, // nq=2, each query has 4 results (2 groups x 2)
			GroupByFieldValue: &schemapb.FieldData{
				Type:      schemapb.DataType_Int64,
				FieldName: "category",
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							// Query 1: groups A(100), A(100), B(200), B(200)
							// Query 2: groups C(300), C(300), D(400), D(400)
							LongData: &schemapb.LongArray{Data: []int64{100, 100, 200, 200, 300, 300, 400, 400}},
						},
					},
				},
			},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "price",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{20, 25, 10, 15, 50, 55, 30, 35}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "price", Ascending: true},
		},
		groupByFieldId: 1, // Enable group_by
		groupSize:      2,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// Query 1: group B (price 10) before group A (price 20) -> [3,4,1,2]
	// Query 2: group D (price 30) before group C (price 50) -> [7,8,5,6]
	expectedIds := []int64{3, 4, 1, 2, 7, 8, 5, 6}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetIntId().Data)

	expectedPrices := []int64{10, 15, 20, 25, 30, 35, 50, 55}
	actualPrices := sortedResult.Results.FieldsData[0].GetScalars().GetLongData().Data
	s.Equal(expectedPrices, actualPrices)
}

func (s *SearchOrderSuite) TestOrderByOperatorAppliesOffsetPerQueryForMultipleQueries() {
	// nq=2, topk=4 each.
	// q1 ids[1,2,3,4] price[40,10,30,20] -> sort asc [2,4,3,1] -> offset1/limit2 -> [4,3]
	// q2 ids[5,6,7,8] price[80,50,70,60] -> sort asc [6,8,7,5] -> offset1/limit2 -> [8,7]
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5, 6, 7, 8}}}},
			Scores: []float32{0.9, 0.8, 0.7, 0.6, 0.5, 0.4, 0.3, 0.2},
			TopK:   4,
			Topks:  []int64{4, 4},
			FieldsData: []*schemapb.FieldData{{
				Type:      schemapb.DataType_Int64,
				FieldName: "price",
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{40, 10, 30, 20, 80, 50, 70, 60}}},
				}},
			}},
		},
	}

	op := &orderByOperator{
		orderByFields:  []OrderByField{{FieldName: "price", Ascending: true}},
		groupByFieldId: -1,
		limit:          2,
		offset:         1,
	}
	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sliced := outputs.GetResults()

	// per-query pages: q1 -> [4,3], q2 -> [8,7]; a global slice would drop q2's page entirely.
	s.Equal([]int64{4, 3, 8, 7}, sliced.GetIds().GetIntId().GetData())
	s.Equal([]int64{20, 30, 60, 70}, sliced.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	s.Equal([]float32{0.6, 0.7, 0.2, 0.3}, sliced.GetScores())
	s.Equal([]int64{2, 2}, sliced.GetTopks()) // each query keeps its own page size
}

func (s *SearchOrderSuite) TestOrderByOperatorAppliesGroupOffsetPerQueryForMultipleQueries() {
	// nq=2, topk=4 each, 2 groups (size 2) per query.
	// q1 A(ids1,2 p20,25) B(ids3,4 p10,15) -> groups asc by first price [B,A] -> off1/lim1 group -> A=[1,2]
	// q2 C(ids5,6 p50,55) D(ids7,8 p30,35) -> groups asc by first price [D,C] -> off1/lim1 group -> C=[5,6]
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5, 6, 7, 8}}}},
			Scores: []float32{0.9, 0.85, 0.8, 0.75, 0.7, 0.65, 0.6, 0.55},
			TopK:   4,
			Topks:  []int64{4, 4},
			GroupByFieldValues: []*schemapb.FieldData{{
				Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{100, 100, 200, 200, 300, 300, 400, 400}}},
				}},
			}},
			FieldsData: []*schemapb.FieldData{{
				Type:      schemapb.DataType_Int64,
				FieldName: "price",
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{20, 25, 10, 15, 50, 55, 30, 35}}},
				}},
			}},
		},
	}

	op := &orderByOperator{
		orderByFields:  []OrderByField{{FieldName: "price", Ascending: true}},
		groupByFieldId: 1,
		groupSize:      2,
		limit:          1,
		offset:         1,
	}
	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sliced := outputs.GetResults()

	s.Equal([]int64{1, 2, 5, 6}, sliced.GetIds().GetIntId().GetData())
	s.Equal([]int64{20, 25, 50, 55}, sliced.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	s.Equal([]int64{2, 2}, sliced.GetTopks())
}

func (s *SearchOrderSuite) TestPaginateSortedRowsOffsetBeyondLength() {
	indices := []int{0, 1, 2}
	s.Empty(paginateSortedRows(indices, 5, 2))                 // offset > len -> empty
	s.Empty(paginateSortedRows(indices, 3, 0))                 // offset == len -> empty
	s.Equal([]int{1, 2}, paginateSortedRows(indices, 1, 10))   // limit beyond end -> offset..end
	s.Equal([]int{0, 1, 2}, paginateSortedRows(indices, 0, 0)) // no limit -> all
}

func (s *SearchOrderSuite) TestGetOrderByGroupByFieldValueNilAndSelection() {
	s.Nil(getOrderByGroupByFieldValue(nil))

	plural := &schemapb.SearchResultData{
		GroupByFieldValues: []*schemapb.FieldData{{FieldName: "g"}},
	}
	s.Equal("g", getOrderByGroupByFieldValue(plural).GetFieldName())

	legacy := &schemapb.SearchResultData{
		GroupByFieldValue: &schemapb.FieldData{FieldName: "l"},
	}
	s.Equal("l", getOrderByGroupByFieldValue(legacy).GetFieldName())
}

func (s *SearchOrderSuite) TestSortQueryResultsEmptyIndices() {
	op := &orderByOperator{
		orderByFields:  []OrderByField{{FieldName: "price", Ascending: true}},
		groupByFieldId: -1,
	}
	out, err := op.sortQueryResults(&milvuspb.SearchResults{Results: &schemapb.SearchResultData{}}, []int{})
	s.NoError(err)
	s.Empty(out)
}

func (s *SearchOrderSuite) TestSortGroupsByOrderByFieldsEmptyIndices() {
	op := &orderByOperator{
		orderByFields:  []OrderByField{{FieldName: "price", Ascending: true}},
		groupByFieldId: 0,
		groupSize:      1,
	}
	out, err := op.sortGroupsByOrderByFields(&milvuspb.SearchResults{Results: &schemapb.SearchResultData{}}, []int{})
	s.NoError(err)
	s.Empty(out)
}

func (s *SearchOrderSuite) TestReorderFieldDataDimNotDivisibleErrors() {
	indices := []int{0}
	cases := []struct {
		name  string
		field *schemapb.FieldData
	}{
		{"float_vector", &schemapb.FieldData{
			Type: schemapb.DataType_FloatVector, FieldName: "fv",
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:  2,
				Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3}}},
			}},
		}},
		{"binary_vector", &schemapb.FieldData{
			Type: schemapb.DataType_BinaryVector, FieldName: "bv",
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:  16,
				Data: &schemapb.VectorField_BinaryVector{BinaryVector: []byte{0x01, 0x02, 0x03}},
			}},
		}},
		{"float16_vector", &schemapb.FieldData{
			Type: schemapb.DataType_Float16Vector, FieldName: "f16",
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:  2,
				Data: &schemapb.VectorField_Float16Vector{Float16Vector: []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06}},
			}},
		}},
		{"bfloat16_vector", &schemapb.FieldData{
			Type: schemapb.DataType_BFloat16Vector, FieldName: "bf16",
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:  2,
				Data: &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06}},
			}},
		}},
		{"int8_vector", &schemapb.FieldData{
			Type: schemapb.DataType_Int8Vector, FieldName: "i8",
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:  4,
				Data: &schemapb.VectorField_Int8Vector{Int8Vector: []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06}},
			}},
		}},
	}
	for _, c := range cases {
		s.Error(reorderFieldData(c.field, indices), c.name)
	}
}

func (s *SearchOrderSuite) TestReorderFieldDataIndexOutOfBoundsErrors() {
	oob := []int{5} // every field below holds 2 vectors; index 5 is out of range
	cases := []struct {
		name  string
		field *schemapb.FieldData
	}{
		{"float_vector", &schemapb.FieldData{
			Type: schemapb.DataType_FloatVector, FieldName: "fv",
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:  2,
				Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4}}},
			}},
		}},
		{"binary_vector", &schemapb.FieldData{
			Type: schemapb.DataType_BinaryVector, FieldName: "bv",
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:  16,
				Data: &schemapb.VectorField_BinaryVector{BinaryVector: []byte{0x01, 0x02, 0x03, 0x04}},
			}},
		}},
		{"float16_vector", &schemapb.FieldData{
			Type: schemapb.DataType_Float16Vector, FieldName: "f16",
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:  2,
				Data: &schemapb.VectorField_Float16Vector{Float16Vector: []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}},
			}},
		}},
		{"bfloat16_vector", &schemapb.FieldData{
			Type: schemapb.DataType_BFloat16Vector, FieldName: "bf16",
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:  2,
				Data: &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}},
			}},
		}},
		{"sparse_vector", &schemapb.FieldData{
			Type: schemapb.DataType_SparseFloatVector, FieldName: "sv",
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim: 100,
				Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{
					Contents: [][]byte{{0x01, 0x02}, {0x03, 0x04}},
				}},
			}},
		}},
		{"int8_vector", &schemapb.FieldData{
			Type: schemapb.DataType_Int8Vector, FieldName: "i8",
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:  4,
				Data: &schemapb.VectorField_Int8Vector{Int8Vector: []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}},
			}},
		}},
	}
	for _, c := range cases {
		s.Error(reorderFieldData(c.field, oob), c.name)
	}
}

func (s *SearchOrderSuite) TestReorderResultsIndexOutOfBounds() {
	op := &orderByOperator{}
	oob := []int{5}
	longIDs := func() *schemapb.IDs {
		return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}}}}
	}

	// int IDs
	s.Error(op.reorderResults(&milvuspb.SearchResults{Results: &schemapb.SearchResultData{
		Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
	}}, oob), "int_ids")

	// string IDs
	s.Error(op.reorderResults(&milvuspb.SearchResults{Results: &schemapb.SearchResultData{
		Ids: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"a"}}}},
	}}, oob), "str_ids")

	// distances (IDs long enough so the distances check is the one that trips)
	s.Error(op.reorderResults(&milvuspb.SearchResults{Results: &schemapb.SearchResultData{
		Ids: longIDs(), Distances: []float32{0.1},
	}}, oob), "distances")

	// recalls
	s.Error(op.reorderResults(&milvuspb.SearchResults{Results: &schemapb.SearchResultData{
		Ids: longIDs(), Recalls: []float32{0.1},
	}}, oob), "recalls")

	// element indices
	s.Error(op.reorderResults(&milvuspb.SearchResults{Results: &schemapb.SearchResultData{
		Ids: longIDs(), ElementIndices: &schemapb.LongArray{Data: []int64{10}},
	}}, oob), "element_indices")
}

func (s *SearchOrderSuite) TestOrderByRunReturnsSortError() {
	result := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{
		Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}}}},
		Scores: []float32{0.9, 0.8, 0.7},
		Topks:  []int64{3},
		FieldsData: []*schemapb.FieldData{{
			Type: schemapb.DataType_Int64, FieldName: "price",
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10}}}, // 1 value for 3 rows
			}},
		}},
	}}
	op := &orderByOperator{
		orderByFields:  []OrderByField{{FieldName: "price", Ascending: true}},
		groupByFieldId: -1,
	}
	_, err := op.run(context.Background(), result)
	s.Error(err)
}

func (s *SearchOrderSuite) TestOrderByRunReturnsReorderError() {
	result := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{
		Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
		Scores: []float32{0.9, 0.8},
		Topks:  []int64{2},
		FieldsData: []*schemapb.FieldData{
			{
				Type: schemapb.DataType_Int64, FieldName: "price",
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{20, 10}}},
				}},
			},
			{
				Type: schemapb.DataType_FloatVector, FieldName: "vec",
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					Dim:  2,
					Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3}}}, // 3 not divisible by dim 2
				}},
			},
		},
	}}
	op := &orderByOperator{
		orderByFields:  []OrderByField{{FieldName: "price", Ascending: true}},
		groupByFieldId: -1,
	}
	_, err := op.run(context.Background(), result)
	s.Error(err)
}

func (s *SearchOrderSuite) TestSortGroupsByOrderByFieldsReturnsSortError() {
	result := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{
		Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}}}},
		GroupByFieldValues: []*schemapb.FieldData{{
			Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{100, 100, 200, 200}}},
			}},
		}},
		FieldsData: []*schemapb.FieldData{{
			Type: schemapb.DataType_Int64, FieldName: "price",
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10}}}, // 1 value for 4 rows
			}},
		}},
	}}
	op := &orderByOperator{
		orderByFields:  []OrderByField{{FieldName: "price", Ascending: true}},
		groupByFieldId: 1,
		groupSize:      2,
	}
	_, err := op.sortGroupsByOrderByFields(result, []int{0, 1, 2, 3})
	s.Error(err)
}

func (s *SearchOrderSuite) TestSortGroupsByOrderByFieldsNilGroupValueReturnsSortError() {
	result := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{
		Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}}}},
		FieldsData: []*schemapb.FieldData{{
			Type: schemapb.DataType_Int64, FieldName: "price",
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10}}},
			}},
		}},
	}}
	op := &orderByOperator{
		orderByFields:  []OrderByField{{FieldName: "price", Ascending: true}},
		groupByFieldId: 1,
		groupSize:      2,
	}
	_, err := op.sortGroupsByOrderByFields(result, []int{0, 1, 2})
	s.Error(err)
}

func (s *SearchOrderSuite) TestOrderByOperatorDescending() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7, 0.6},
			Topks:  []int64{4},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "price",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{30, 10, 40, 20}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "price", Ascending: false},
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// After descending sort by price: 40, 30, 20, 10
	expectedIds := []int64{3, 1, 4, 2}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetIntId().Data)
}

func (s *SearchOrderSuite) TestOrderByOperatorNullableScalarNullOrdering() {
	makeResult := func() *milvuspb.SearchResults {
		return &milvuspb.SearchResults{
			Results: &schemapb.SearchResultData{
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}},
					},
				},
				Scores: []float32{0.9, 0.8, 0.7, 0.6},
				Topks:  []int64{4},
				FieldsData: []*schemapb.FieldData{
					{
						Type:      schemapb.DataType_Int64,
						FieldName: "price",
						Field: &schemapb.FieldData_Scalars{
							Scalars: &schemapb.ScalarField{
								ValidData: []bool{true, false, true, false},
								Data: &schemapb.ScalarField_LongData{
									LongData: &schemapb.LongArray{Data: []int64{30, 10, 40, 20}},
								},
							},
						},
					},
				},
			},
		}
	}

	tests := []struct {
		name          string
		orderBy       OrderByField
		expectedIDs   []int64
		expectedValid []bool
	}{
		{
			name:          "asc_default_nulls_last",
			orderBy:       OrderByField{FieldName: "price", Ascending: true, NullsFirst: false},
			expectedIDs:   []int64{1, 3, 2, 4},
			expectedValid: []bool{true, true, false, false},
		},
		{
			name:          "desc_default_nulls_first",
			orderBy:       OrderByField{FieldName: "price", Ascending: false, NullsFirst: true},
			expectedIDs:   []int64{2, 4, 3, 1},
			expectedValid: []bool{false, false, true, true},
		},
		{
			name:          "asc_explicit_nulls_first",
			orderBy:       OrderByField{FieldName: "price", Ascending: true, NullsFirst: true},
			expectedIDs:   []int64{2, 4, 1, 3},
			expectedValid: []bool{false, false, true, true},
		},
		{
			name:          "desc_explicit_nulls_last",
			orderBy:       OrderByField{FieldName: "price", Ascending: false, NullsFirst: false},
			expectedIDs:   []int64{3, 1, 2, 4},
			expectedValid: []bool{true, true, false, false},
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			op := &orderByOperator{
				orderByFields:  []OrderByField{tt.orderBy},
				groupByFieldId: -1,
			}

			outputs, err := op.run(context.Background(), makeResult())
			s.NoError(err)
			sortedResult := outputs

			s.Equal(tt.expectedIDs, sortedResult.Results.Ids.GetIntId().Data)
			s.Equal(tt.expectedValid, typeutil.GetFieldDataValidData(sortedResult.Results.FieldsData[0]))
		})
	}
}

func (s *SearchOrderSuite) TestOrderByOperatorMissingField() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2}},
				},
			},
			Scores:     []float32{0.9, 0.8},
			FieldsData: []*schemapb.FieldData{},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "nonexistent", Ascending: true},
		},
		groupByFieldId: -1,
	}

	_, err := op.run(context.Background(), result)
	s.Error(err)
	s.Contains(err.Error(), "not found")
}

func (s *SearchOrderSuite) TestOrderByOperatorEmptyResults() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids:        nil,
			Scores:     []float32{},
			FieldsData: []*schemapb.FieldData{},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "price", Ascending: true},
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	s.NotNil(outputs)
}

func (s *SearchOrderSuite) TestOrderByOperatorNoOrderBy() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7},
		},
	}

	op := &orderByOperator{
		orderByFields:  []OrderByField{},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// Should be unchanged
	s.Equal([]int64{1, 2, 3}, sortedResult.Results.Ids.GetIntId().Data)
}

func (s *SearchOrderSuite) TestOrderByOperatorWithGroupBy() {
	// Create result with GroupByFieldValue where groups have varying sizes
	// Group 1: ids [1,2] with group value "A", prices [30, 25]
	// Group 2: ids [3] with group value "B", price [10]
	// Group 3: ids [4,5,6] with group value "C", prices [20, 15, 18]
	// After order_by price:asc (by first row in each group), groups should be ordered: B(10), C(20), A(30)
	// Final order: [3, 4, 5, 6, 1, 2]
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5, 6}},
				},
			},
			Scores: []float32{0.9, 0.85, 0.8, 0.75, 0.7, 0.65},
			Topks:  []int64{6},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "price",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{30, 25, 10, 20, 15, 18}},
							},
						},
					},
				},
			},
			// Group-by column via the plural channel — orderBy reads plural only
			// after the Step 3.3c.3 redo; task-output boundary handles legacy
			// wire downgrade.
			// "A", "A", "B", "C", "C", "C"
			GroupByFieldValues: []*schemapb.FieldData{{
				Type: schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: []string{"A", "A", "B", "C", "C", "C"}},
						},
					},
				},
			}},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "price", Ascending: true},
		},
		groupByFieldId: 100, // Any value >= 0 indicates group_by mode
		groupSize:      3,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// After sorting by first row's price in each group:
	// Group B (price=10) -> Group C (price=20) -> Group A (price=30)
	// Final order: [3, 4, 5, 6, 1, 2]
	expectedIds := []int64{3, 4, 5, 6, 1, 2}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetIntId().Data)

	// Verify group by values are also reordered correctly (plural channel).
	expectedGroupValues := []string{"B", "C", "C", "C", "A", "A"}
	s.Require().Len(sortedResult.Results.GetGroupByFieldValues(), 1)
	actualGroupValues := sortedResult.Results.GetGroupByFieldValues()[0].GetScalars().GetStringData().Data
	s.Equal(expectedGroupValues, actualGroupValues)
}

func (s *SearchOrderSuite) TestOrderByOperatorMultiField() {
	// Test tie-breaking: sort by category:asc, then by price:desc
	// Same category should be ordered by price descending
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7, 0.6, 0.5},
			Topks:  []int64{5},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_VarChar,
					FieldName: "category",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_StringData{
								StringData: &schemapb.StringArray{Data: []string{"B", "A", "B", "A", "A"}},
							},
						},
					},
				},
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "price",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{100, 200, 150, 50, 300}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "category", Ascending: true}, // First sort by category asc
			{FieldName: "price", Ascending: false},   // Then by price desc
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// Category A: ids 2(200), 4(50), 5(300) -> sorted by price desc: 5(300), 2(200), 4(50)
	// Category B: ids 1(100), 3(150) -> sorted by price desc: 3(150), 1(100)
	// Final order: A first (5, 2, 4), then B (3, 1)
	expectedIds := []int64{5, 2, 4, 3, 1}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetIntId().Data)

	// Verify categories are in order
	expectedCategories := []string{"A", "A", "A", "B", "B"}
	actualCategories := sortedResult.Results.FieldsData[0].GetScalars().GetStringData().Data
	s.Equal(expectedCategories, actualCategories)

	// Verify prices within each category are descending
	expectedPrices := []int64{300, 200, 50, 150, 100}
	actualPrices := sortedResult.Results.FieldsData[1].GetScalars().GetLongData().Data
	s.Equal(expectedPrices, actualPrices)
}

func (s *SearchOrderSuite) TestOrderByOperatorStringIds() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_StrId{
					StrId: &schemapb.StringArray{Data: []string{"id_a", "id_b", "id_c", "id_d"}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7, 0.6},
			Topks:  []int64{4},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "priority",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{3, 1, 4, 2}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "priority", Ascending: true},
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// After sorting by priority asc: 1, 2, 3, 4
	// Original: id_a(3), id_b(1), id_c(4), id_d(2)
	// Sorted: id_b(1), id_d(2), id_a(3), id_c(4)
	expectedIds := []string{"id_b", "id_d", "id_a", "id_c"}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetStrId().Data)

	// Verify scores are also reordered
	expectedScores := []float32{0.8, 0.6, 0.9, 0.7}
	s.Equal(expectedScores, sortedResult.Results.Scores)
}

func (s *SearchOrderSuite) TestCompareFieldDataAtJSON() {
	jsonField := &schemapb.FieldData{
		Type:      schemapb.DataType_JSON,
		FieldName: "metadata",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_JsonData{
					JsonData: &schemapb.JSONArray{Data: [][]byte{
						[]byte(`{"a": 2}`),
						[]byte(`{"a": 10}`),
						[]byte(`{"b": 1}`),
					}},
				},
			},
		},
	}

	// JSON comparison is byte-level, so "2" > "1" (comparing '2' vs '1' in "10")
	// This tests the documented behavior that JSON sorting is lexicographic
	cmp, err := compareFieldDataAt(jsonField, 0, 1, true)
	s.NoError(err)
	s.Greater(cmp, 0) // {"a": 2} > {"a": 10} in byte comparison because '2' > '1'

	// Different keys
	cmp, err = compareFieldDataAt(jsonField, 0, 2, true)
	s.NoError(err)
	s.Less(cmp, 0) // {"a": ...} < {"b": ...} because 'a' < 'b'
}

func (s *SearchOrderSuite) TestReorderFieldDataFloatVector() {
	dim := 4
	// 3 vectors, each with dim=4
	vectorField := &schemapb.FieldData{
		Type:      schemapb.DataType_FloatVector,
		FieldName: "embedding",
		Field: &schemapb.FieldData_Vectors{
			Vectors: &schemapb.VectorField{
				Dim: int64(dim),
				Data: &schemapb.VectorField_FloatVector{
					FloatVector: &schemapb.FloatArray{
						Data: []float32{
							1.0, 1.1, 1.2, 1.3, // vector 0
							2.0, 2.1, 2.2, 2.3, // vector 1
							3.0, 3.1, 3.2, 3.3, // vector 2
						},
					},
				},
			},
		},
	}

	// Reorder: [2, 0, 1]
	indices := []int{2, 0, 1}
	err := reorderFieldData(vectorField, indices)
	s.NoError(err)

	expectedData := []float32{
		3.0, 3.1, 3.2, 3.3, // was vector 2
		1.0, 1.1, 1.2, 1.3, // was vector 0
		2.0, 2.1, 2.2, 2.3, // was vector 1
	}
	actualData := vectorField.GetVectors().GetFloatVector().GetData()
	s.Equal(expectedData, actualData)
}

func (s *SearchOrderSuite) TestCompareFieldDataAtDouble() {
	mustCompare := func(field *schemapb.FieldData, i, j int) int {
		cmp, err := compareFieldDataAt(field, i, j, true)
		s.NoError(err)
		return cmp
	}

	doubleField := &schemapb.FieldData{
		Type:      schemapb.DataType_Double,
		FieldName: "score",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_DoubleData{
					DoubleData: &schemapb.DoubleArray{Data: []float64{1.5, 2.5, 1.5}},
				},
			},
		},
	}
	s.Equal(-1, mustCompare(doubleField, 0, 1)) // 1.5 < 2.5
	s.Equal(1, mustCompare(doubleField, 1, 0))  // 2.5 > 1.5
	s.Equal(0, mustCompare(doubleField, 0, 2))  // 1.5 == 1.5
}

func (s *SearchOrderSuite) TestCompareFieldDataAtInt32() {
	mustCompare := func(field *schemapb.FieldData, i, j int) int {
		cmp, err := compareFieldDataAt(field, i, j, true)
		s.NoError(err)
		return cmp
	}

	int32Field := &schemapb.FieldData{
		Type:      schemapb.DataType_Int32,
		FieldName: "count",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_IntData{
					IntData: &schemapb.IntArray{Data: []int32{10, 20, 10}},
				},
			},
		},
	}
	s.Equal(-1, mustCompare(int32Field, 0, 1)) // 10 < 20
	s.Equal(1, mustCompare(int32Field, 1, 0))  // 20 > 10
	s.Equal(0, mustCompare(int32Field, 0, 2))  // 10 == 10
}

func (s *SearchOrderSuite) TestExtractJSONValue() {
	jsonData := []byte(`{"price": 99.99, "name": "product", "active": true, "count": 42}`)

	// Extract number
	result := extractJSONValue(jsonData, "/price")
	s.True(result.Exists())
	s.Equal(99.99, result.Float())

	// Extract string
	result = extractJSONValue(jsonData, "/name")
	s.True(result.Exists())
	s.Equal("product", result.String())

	// Extract boolean
	result = extractJSONValue(jsonData, "/active")
	s.True(result.Exists())
	s.True(result.Bool())

	// Extract integer
	result = extractJSONValue(jsonData, "/count")
	s.True(result.Exists())
	s.Equal(int64(42), result.Int())

	// Non-existent path
	result = extractJSONValue(jsonData, "/nonexistent")
	s.False(result.Exists())

	// Empty path returns empty result
	result = extractJSONValue(jsonData, "")
	s.False(result.Exists())

	// Nested path
	nestedJSON := []byte(`{"user": {"profile": {"age": 30}}}`)
	result = extractJSONValue(nestedJSON, "/user/profile/age")
	s.True(result.Exists())
	s.Equal(int64(30), result.Int())

	// Key with literal slash (escaped as ~1 in JSON Pointer)
	jsonWithSlash := []byte(`{"key/with/slash": 100}`)
	result = extractJSONValue(jsonWithSlash, "/key~1with~1slash")
	s.True(result.Exists())
	s.Equal(int64(100), result.Int())

	// Key with literal tilde (escaped as ~0 in JSON Pointer)
	jsonWithTilde := []byte(`{"key~tilde": 200}`)
	result = extractJSONValue(jsonWithTilde, "/key~0tilde")
	s.True(result.Exists())
	s.Equal(int64(200), result.Int())

	// Key with dot (should be escaped for gjson)
	jsonWithDot := []byte(`{"key.with.dot": 300}`)
	result = extractJSONValue(jsonWithDot, "/key.with.dot")
	s.True(result.Exists())
	s.Equal(int64(300), result.Int())
}

func (s *SearchOrderSuite) TestCompareJSONValues() {
	// Number comparison
	a := extractJSONValue([]byte(`{"v": 10}`), "/v")
	b := extractJSONValue([]byte(`{"v": 20}`), "/v")
	s.Equal(-1, compareJSONValues(a, b, true)) // 10 < 20
	s.Equal(1, compareJSONValues(b, a, true))  // 20 > 10
	s.Equal(0, compareJSONValues(a, a, true))  // 10 == 10

	// String comparison
	a = extractJSONValue([]byte(`{"v": "apple"}`), "/v")
	b = extractJSONValue([]byte(`{"v": "banana"}`), "/v")
	s.Equal(-1, compareJSONValues(a, b, true)) // "apple" < "banana"
	s.Equal(1, compareJSONValues(b, a, true))  // "banana" > "apple"

	// Boolean comparison (false < true)
	a = extractJSONValue([]byte(`{"v": false}`), "/v")
	b = extractJSONValue([]byte(`{"v": true}`), "/v")
	s.Equal(-1, compareJSONValues(a, b, true)) // false < true
	s.Equal(1, compareJSONValues(b, a, true))  // true > false

	// Non-existent values
	a = extractJSONValue([]byte(`{}`), "/v")
	b = extractJSONValue([]byte(`{"v": 10}`), "/v")
	s.Equal(-1, compareJSONValues(a, b, true))  // NULLS FIRST: null < 10
	s.Equal(1, compareJSONValues(b, a, true))   // NULLS FIRST: 10 > null
	s.Equal(1, compareJSONValues(a, b, false))  // NULLS LAST: null > 10
	s.Equal(-1, compareJSONValues(b, a, false)) // NULLS LAST: 10 < null

	// Both non-existent
	a = extractJSONValue([]byte(`{}`), "/v")
	b = extractJSONValue([]byte(`{}`), "/v")
	s.Equal(0, compareJSONValues(a, b, true)) // null == null

	// Explicit JSON null value (type gjson.Null)
	a = extractJSONValue([]byte(`{"v": null}`), "/v")
	b = extractJSONValue([]byte(`{"v": 10}`), "/v")
	s.Equal(-1, compareJSONValues(a, b, true))  // NULLS FIRST: null < 10
	s.Equal(1, compareJSONValues(b, a, true))   // NULLS FIRST: 10 > null
	s.Equal(1, compareJSONValues(a, b, false))  // NULLS LAST: null > 10
	s.Equal(-1, compareJSONValues(b, a, false)) // NULLS LAST: 10 < null

	// Both explicit null
	a = extractJSONValue([]byte(`{"v": null}`), "/v")
	b = extractJSONValue([]byte(`{"v": null}`), "/v")
	s.Equal(0, compareJSONValues(a, b, true)) // null == null

	// Explicit null vs non-existent (both treated as null)
	a = extractJSONValue([]byte(`{"v": null}`), "/v")
	b = extractJSONValue([]byte(`{}`), "/v")
	s.Equal(0, compareJSONValues(a, b, true)) // null == null
}

func (s *SearchOrderSuite) TestOrderByOperatorWithJSONPath() {
	// Create result with JSON field containing nested data
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7, 0.6},
			Topks:  []int64{4},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_JSON,
					FieldName: "metadata",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_JsonData{
								JsonData: &schemapb.JSONArray{Data: [][]byte{
									[]byte(`{"price": 30, "category": "A"}`),
									[]byte(`{"price": 10, "category": "B"}`),
									[]byte(`{"price": 40, "category": "A"}`),
									[]byte(`{"price": 20, "category": "B"}`),
								}},
							},
						},
					},
				},
			},
		},
	}

	// Sort by metadata["price"] ascending
	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "metadata", FieldID: 100, JSONPath: "/price", Ascending: true, NullsFirst: false},
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// After ascending sort by price: 10, 20, 30, 40
	// Original order: 30(id=1), 10(id=2), 40(id=3), 20(id=4)
	// Sorted order: 10(id=2), 20(id=4), 30(id=1), 40(id=3)
	expectedIds := []int64{2, 4, 1, 3}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetIntId().Data)
}

func (s *SearchOrderSuite) TestOrderByOperatorWithJSONPathDescending() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7},
			Topks:  []int64{3},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_JSON,
					FieldName: "data",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_JsonData{
								JsonData: &schemapb.JSONArray{Data: [][]byte{
									[]byte(`{"score": 100}`),
									[]byte(`{"score": 300}`),
									[]byte(`{"score": 200}`),
								}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "data", FieldID: 100, JSONPath: "/score", Ascending: false, NullsFirst: true},
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// After descending sort: 300, 200, 100
	// Original: 100(id=1), 300(id=2), 200(id=3)
	// Sorted: 300(id=2), 200(id=3), 100(id=1)
	expectedIds := []int64{2, 3, 1}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetIntId().Data)
}

func (s *SearchOrderSuite) TestOrderByOperatorWithMissingJSONPath() {
	makeResult := func() *milvuspb.SearchResults {
		return &milvuspb.SearchResults{
			Results: &schemapb.SearchResultData{
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5}},
					},
				},
				Scores: []float32{0.9, 0.8, 0.7, 0.6, 0.5},
				Topks:  []int64{5},
				FieldsData: []*schemapb.FieldData{
					{
						Type:      schemapb.DataType_JSON,
						FieldName: "metadata",
						Field: &schemapb.FieldData_Scalars{
							Scalars: &schemapb.ScalarField{
								Data: &schemapb.ScalarField_JsonData{
									JsonData: &schemapb.JSONArray{Data: [][]byte{
										[]byte(`{"price": 30}`),
										[]byte(`{}`),
										[]byte(`{"price": 10}`),
										[]byte(`{"other": 99}`),
										[]byte(`{"price": null}`),
									}},
								},
							},
						},
					},
				},
			},
		}
	}

	tests := []struct {
		name        string
		orderBy     OrderByField
		expectedIDs []int64
	}{
		{
			name:        "asc_default_nulls_last",
			orderBy:     OrderByField{FieldName: "metadata", FieldID: 100, JSONPath: "/price", Ascending: true, NullsFirst: false},
			expectedIDs: []int64{3, 1, 2, 4, 5},
		},
		{
			name:        "desc_default_nulls_first",
			orderBy:     OrderByField{FieldName: "metadata", FieldID: 100, JSONPath: "/price", Ascending: false, NullsFirst: true},
			expectedIDs: []int64{2, 4, 5, 1, 3},
		},
		{
			name:        "desc_explicit_nulls_last",
			orderBy:     OrderByField{FieldName: "metadata", FieldID: 100, JSONPath: "/price", Ascending: false, NullsFirst: false},
			expectedIDs: []int64{1, 3, 2, 4, 5},
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			op := &orderByOperator{
				orderByFields:  []OrderByField{tt.orderBy},
				groupByFieldId: -1,
			}

			outputs, err := op.run(context.Background(), makeResult())
			s.NoError(err)
			sortedResult := outputs

			s.Equal(tt.expectedIDs, sortedResult.Results.Ids.GetIntId().Data)
		})
	}
}

func (s *SearchOrderSuite) TestOrderByOperatorJSONNullsUseSecondaryKey() {
	const groupFieldID = 102
	rows := []struct {
		id       int64
		metadata string
	}{
		{3, `{}`},
		{5, `{"price": 7}`},
		{2, ""}, // SQL NULL
		{4, `{"price": 0}`},
		{1, `{"price": null}`},
	}
	orderings := []struct {
		name       string
		ascending  bool
		nullsFirst bool
		want       []int64
	}{
		{"asc_nulls_first", true, true, []int64{1, 2, 3, 4, 5}},
		{"asc_nulls_last", true, false, []int64{4, 5, 1, 2, 3}},
		{"desc_nulls_first", false, true, []int64{1, 2, 3, 5, 4}},
		{"desc_nulls_last", false, false, []int64{5, 4, 1, 2, 3}},
	}

	for _, mode := range []struct {
		name         string
		rowsPerGroup int64
	}{
		{"regular", 1},
		{"grouped", 2},
	} {
		s.Run(mode.name, func() {
			var ids, groupKeys []int64
			var scores []float32
			var metadata [][]byte
			var valid []bool
			for _, row := range rows {
				for member := range mode.rowsPerGroup {
					// Group members have IDs that would be separated by a row sort.
					ids = append(ids, row.id+100*member)
					groupKeys = append(groupKeys, row.id)
					scores = append(scores, -float32(len(ids)))
					metadata = append(metadata, []byte(row.metadata))
					valid = append(valid, row.metadata != "")
				}
			}
			jsonField := &schemapb.FieldData{
				Type:      schemapb.DataType_JSON,
				FieldName: "metadata",
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: metadata}},
				}},
			}
			typeutil.SetFieldDataValidData(jsonField, valid)
			result := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{
				Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
				Scores: scores,
				Topks:  []int64{int64(len(ids))},
				FieldsData: []*schemapb.FieldData{
					jsonField,
					makeTestInt64Field(101, "id", ids),
				},
			}}
			groupByFieldID := int64(-1)
			if mode.rowsPerGroup > 1 {
				groupByFieldID = groupFieldID
				result.Results.GroupByFieldValues = []*schemapb.FieldData{
					makeTestInt64Field(groupByFieldID, "group_key", groupKeys),
				}
			}

			for _, ordering := range orderings {
				s.Run(ordering.name, func() {
					op := &orderByOperator{
						orderByFields: []OrderByField{
							{FieldName: "metadata", JSONPath: "/price", Ascending: ordering.ascending, NullsFirst: ordering.nullsFirst},
							{FieldName: "id", Ascending: true},
						},
						groupByFieldId: groupByFieldID,
						groupSize:      mode.rowsPerGroup,
					}
					var want []int64
					for _, id := range ordering.want {
						for member := range mode.rowsPerGroup {
							want = append(want, id+100*member)
						}
					}

					outputs, err := op.run(context.Background(), proto.CloneOf(result))
					s.Require().NoError(err)
					s.Equal(want, outputs.GetResults().GetIds().GetIntId().GetData())
				})
			}
		})
	}
}

func (s *SearchOrderSuite) TestOrderByOperatorDynamicJSONNullOrdering() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7, 0.6},
			Topks:  []int64{4},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_JSON,
					FieldName: "$meta",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_JsonData{
								JsonData: &schemapb.JSONArray{Data: [][]byte{
									[]byte(`{"dyn_price": 30}`),
									[]byte(`{}`),
									[]byte(`{"dyn_price": 10}`),
									[]byte(`{"dyn_price": null}`),
								}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "$meta", FieldID: 100, JSONPath: "/dyn_price", Ascending: false, NullsFirst: true, IsDynamicField: true},
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	s.Equal([]int64{2, 4, 1, 3}, sortedResult.Results.Ids.GetIntId().Data)
}

func (s *SearchOrderSuite) TestParseOrderByFieldsWithJSONPath() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "metadata", DataType: schemapb.DataType_JSON},
			{FieldID: 102, Name: "score", DataType: schemapb.DataType_Float},
		},
	}

	// Test JSON path with ascending
	params := []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `metadata["price"]:asc`}}
	result, err := parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("metadata", result[0].FieldName)
	s.Equal(int64(101), result[0].FieldID)
	s.Equal("/price", result[0].JSONPath)
	s.True(result[0].Ascending)
	s.False(result[0].NullsFirst)
	s.Equal("metadata", result[0].OutputFieldName) // Regular JSON: request whole field
	s.False(result[0].IsDynamicField)              // Not a dynamic field

	// Test JSON path with descending
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `metadata["rating"]:desc:nulls_last`}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("metadata", result[0].FieldName)
	s.Equal("/rating", result[0].JSONPath)
	s.False(result[0].Ascending)
	s.False(result[0].NullsFirst)
	s.Equal("metadata", result[0].OutputFieldName) // Regular JSON: request whole field
	s.False(result[0].IsDynamicField)

	// Test mixed: regular field + JSON path
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `score:desc,metadata["price"]:asc`}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 2)
	// First field: regular
	s.Equal("score", result[0].FieldName)
	s.Equal("", result[0].JSONPath)
	s.False(result[0].Ascending)
	s.True(result[0].NullsFirst)
	// Second field: JSON path
	s.Equal("metadata", result[1].FieldName)
	s.Equal("/price", result[1].JSONPath)
	s.True(result[1].Ascending)
	s.False(result[1].NullsFirst)

	// Test nested JSON path
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `metadata["user"]["age"]:asc`}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("metadata", result[0].FieldName)
	s.Equal("/user/age", result[0].JSONPath)
}

func (s *SearchOrderSuite) TestParseOrderByFieldsWithDynamicField() {
	schema := &schemapb.CollectionSchema{
		EnableDynamicField: true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector},
			{FieldID: 102, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
		},
	}

	// Test dynamic field key without brackets (age -> $meta["age"])
	params := []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "age:asc"}}
	result, err := parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("$meta", result[0].FieldName)
	s.Equal(int64(102), result[0].FieldID)
	s.Equal("/age", result[0].JSONPath)
	s.True(result[0].Ascending)
	s.False(result[0].NullsFirst)
	s.Equal("age", result[0].OutputFieldName) // Dynamic field: use original key for requery
	s.True(result[0].IsDynamicField)          // Is a dynamic field - QueryNode extracts subfield

	// Test dynamic field with explicit path
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `$meta["category"]:desc:nulls_last`}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("$meta", result[0].FieldName)
	s.Equal("/category", result[0].JSONPath)
	s.False(result[0].Ascending)
	s.False(result[0].NullsFirst)
	s.Equal(`$meta["category"]`, result[0].OutputFieldName) // Explicit path for requery
	s.True(result[0].IsDynamicField)

	// Test unknown field with brackets treated as dynamic (e.g., dyn_meta["price"])
	// outputFieldName should be baseName ("dyn_meta"), NOT fieldSpec ("dyn_meta[\"price\"]"),
	// because the output field parser would reject multi-level dynamic paths like $meta["dyn_meta"]["price"].
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `dyn_meta["price"]:asc`}}
	result, err = parseOrderByFields(params, schema)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal("$meta", result[0].FieldName)
	s.Equal("/dyn_meta/price", result[0].JSONPath)
	s.True(result[0].Ascending)
	s.False(result[0].NullsFirst)
	s.Equal("dyn_meta", result[0].OutputFieldName) // Base name only; full path would cause multi-level rejection
	s.True(result[0].IsDynamicField)
}

func (s *SearchOrderSuite) TestSplitOrderByFieldOptions() {
	// Simple field
	field, dir, nullOrdering, err := splitOrderByFieldOptions("name:asc")
	s.NoError(err)
	s.Equal("name", field)
	s.Equal("asc", dir)
	s.Equal("", nullOrdering)

	// Field without direction
	field, dir, nullOrdering, err = splitOrderByFieldOptions("name")
	s.NoError(err)
	s.Equal("name", field)
	s.Equal("", dir)
	s.Equal("", nullOrdering)

	// JSON path with direction
	field, dir, nullOrdering, err = splitOrderByFieldOptions(`metadata["price"]:desc`)
	s.NoError(err)
	s.Equal(`metadata["price"]`, field)
	s.Equal("desc", dir)
	s.Equal("", nullOrdering)

	// JSON path without direction
	field, dir, nullOrdering, err = splitOrderByFieldOptions(`metadata["price"]`)
	s.NoError(err)
	s.Equal(`metadata["price"]`, field)
	s.Equal("", dir)
	s.Equal("", nullOrdering)

	// Nested JSON path with direction
	field, dir, nullOrdering, err = splitOrderByFieldOptions(`data["user"]["age"]:asc`)
	s.NoError(err)
	s.Equal(`data["user"]["age"]`, field)
	s.Equal("asc", dir)
	s.Equal("", nullOrdering)

	// JSON path with colon in value and explicit null ordering
	field, dir, nullOrdering, err = splitOrderByFieldOptions(`metadata["key:with:colons"]:asc:nulls_last`)
	s.NoError(err)
	s.Equal(`metadata["key:with:colons"]`, field)
	s.Equal("asc", dir)
	s.Equal("nulls_last", nullOrdering)

	_, _, _, err = splitOrderByFieldOptions(`metadata["price"]:asc:nulls_last:extra`)
	s.Error(err)
	s.Contains(err.Error(), "too many order_by field options")
}

func (s *SearchOrderSuite) TestJSONPointerToGjsonPath() {
	// Simple path
	s.Equal("price", jsonPointerToGjsonPath("/price"))

	// Nested path
	s.Equal("user.profile.age", jsonPointerToGjsonPath("/user/profile/age"))

	// Key with literal slash (escaped as ~1)
	s.Equal("key/with/slash", jsonPointerToGjsonPath("/key~1with~1slash"))

	// Key with literal tilde (escaped as ~0)
	s.Equal("key~tilde", jsonPointerToGjsonPath("/key~0tilde"))

	// Key with dot (escaped for gjson)
	s.Equal(`key\.with\.dot`, jsonPointerToGjsonPath("/key.with.dot"))

	// Combined: nested path with special characters
	s.Equal(`user.profile\.v2.score`, jsonPointerToGjsonPath("/user/profile.v2/score"))

	// Empty path
	s.Equal("", jsonPointerToGjsonPath(""))
	s.Equal("", jsonPointerToGjsonPath("/"))

	// Path without leading slash
	s.Equal("price", jsonPointerToGjsonPath("price"))
}

func (s *SearchOrderSuite) TestParseOrderByFieldsErrors() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector},
			{FieldID: 102, Name: "score", DataType: schemapb.DataType_Float},
			{FieldID: 103, Name: "metadata", DataType: schemapb.DataType_JSON},
		},
	}

	// Test invalid direction
	params := []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "score:invalid"}}
	_, err := parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "invalid order direction")

	// Test non-JSON field with brackets
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `score["key"]:asc`}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "not a JSON type")

	// Test unknown field with brackets and no dynamic field
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: `unknown["key"]:asc`}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "not found")

	// Test unknown field without brackets and no dynamic field
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "unknown_field:asc"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "does not exist")

	// Test unsortable field type (vector)
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "vector:asc"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "unsortable type")

	// Test JSON field without path - not allowed, must use path syntax like metadata["key"]
	params = []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "metadata:asc"}}
	_, err = parseOrderByFields(params, schema)
	s.Error(err)
	s.Contains(err.Error(), "unsortable type")
	s.Contains(err.Error(), "JSON")
}

func (s *SearchOrderSuite) TestCompareFieldDataAtAllTypes() {
	mustCompare := func(field *schemapb.FieldData, i, j int) int {
		cmp, err := compareFieldDataAt(field, i, j, true)
		s.NoError(err)
		return cmp
	}

	// Test Int8/Int16/Int32 comparison
	intField := &schemapb.FieldData{
		Type:      schemapb.DataType_Int32,
		FieldName: "int_field",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_IntData{
					IntData: &schemapb.IntArray{Data: []int32{30, 10, 20}},
				},
			},
		},
	}
	s.Equal(-1, mustCompare(intField, 1, 2)) // 10 < 20
	s.Equal(1, mustCompare(intField, 0, 1))  // 30 > 10
	s.Equal(0, mustCompare(intField, 0, 0))  // 30 == 30

	// Test Float comparison
	floatField := &schemapb.FieldData{
		Type:      schemapb.DataType_Float,
		FieldName: "float_field",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_FloatData{
					FloatData: &schemapb.FloatArray{Data: []float32{3.5, 1.5, 2.5}},
				},
			},
		},
	}
	s.Equal(-1, mustCompare(floatField, 1, 2)) // 1.5 < 2.5
	s.Equal(1, mustCompare(floatField, 0, 1))  // 3.5 > 1.5
	s.Equal(0, mustCompare(floatField, 0, 0))  // 3.5 == 3.5

	// Test Double comparison
	doubleField := &schemapb.FieldData{
		Type:      schemapb.DataType_Double,
		FieldName: "double_field",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_DoubleData{
					DoubleData: &schemapb.DoubleArray{Data: []float64{3.5, 1.5, 2.5}},
				},
			},
		},
	}
	s.Equal(-1, mustCompare(doubleField, 1, 2)) // 1.5 < 2.5
	s.Equal(1, mustCompare(doubleField, 0, 1))  // 3.5 > 1.5
	s.Equal(0, mustCompare(doubleField, 0, 0))  // 3.5 == 3.5

	// Test Bool comparison
	boolField := &schemapb.FieldData{
		Type:      schemapb.DataType_Bool,
		FieldName: "bool_field",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_BoolData{
					BoolData: &schemapb.BoolArray{Data: []bool{true, false, true}},
				},
			},
		},
	}
	s.Equal(1, mustCompare(boolField, 0, 1))  // true > false
	s.Equal(-1, mustCompare(boolField, 1, 0)) // false < true
	s.Equal(0, mustCompare(boolField, 0, 2))  // true == true

	// Test out of bounds returns error
	_, err := compareFieldDataAt(intField, 10, 20, true)
	s.Error(err)
	_, err = compareFieldDataAt(floatField, 10, 20, true)
	s.Error(err)
	_, err = compareFieldDataAt(doubleField, 10, 20, true)
	s.Error(err)
	_, err = compareFieldDataAt(boolField, 10, 20, true)
	s.Error(err)
}

func (s *SearchOrderSuite) TestCompareFieldDataAtNullable() {
	mustCompare := func(field *schemapb.FieldData, i, j int) int {
		cmp, err := compareFieldDataAt(field, i, j, true)
		s.NoError(err)
		return cmp
	}

	// Create field with ValidData (nullable)
	nullableField := &schemapb.FieldData{
		Type:      schemapb.DataType_Int64,
		FieldName: "nullable_field",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{true, false, true}, // Index 1 is null
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: []int64{100, 200, 300}},
				},
			},
		},
	}

	// NULLS FIRST
	s.Equal(1, mustCompare(nullableField, 0, 1))  // 100 > null
	s.Equal(-1, mustCompare(nullableField, 1, 0)) // null < 100
	s.Equal(-1, mustCompare(nullableField, 1, 2)) // null < 300

	cmp, err := compareFieldDataAt(nullableField, 0, 1, false)
	s.NoError(err)
	s.Equal(-1, cmp) // NULLS LAST: 100 < null
	cmp, err = compareFieldDataAt(nullableField, 1, 0, false)
	s.NoError(err)
	s.Equal(1, cmp) // NULLS LAST: null > 100

	// Create field where both are null
	nullableField2 := &schemapb.FieldData{
		Type:      schemapb.DataType_Int64,
		FieldName: "nullable_field2",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{false, false, true}, // Index 0 and 1 are null
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: []int64{100, 200, 300}},
				},
			},
		},
	}
	s.Equal(0, mustCompare(nullableField2, 0, 1)) // null == null
}

func (s *SearchOrderSuite) TestIsSameGroupByValueAllTypes() {
	// Test Int8/Int16/Int32
	intField := &schemapb.FieldData{
		Type: schemapb.DataType_Int32,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_IntData{
					IntData: &schemapb.IntArray{Data: []int32{10, 10, 20}},
				},
			},
		},
	}
	s.True(isSameGroupByValue(intField, 0, 1))  // 10 == 10
	s.False(isSameGroupByValue(intField, 0, 2)) // 10 != 20

	// Test Int64
	int64Field := &schemapb.FieldData{
		Type: schemapb.DataType_Int64,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: []int64{100, 100, 200}},
				},
			},
		},
	}
	s.True(isSameGroupByValue(int64Field, 0, 1))  // 100 == 100
	s.False(isSameGroupByValue(int64Field, 0, 2)) // 100 != 200

	// Test Bool
	boolField := &schemapb.FieldData{
		Type: schemapb.DataType_Bool,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_BoolData{
					BoolData: &schemapb.BoolArray{Data: []bool{true, true, false}},
				},
			},
		},
	}
	s.True(isSameGroupByValue(boolField, 0, 1))  // true == true
	s.False(isSameGroupByValue(boolField, 0, 2)) // true != false

	// Test VarChar (already covered but verify)
	stringField := &schemapb.FieldData{
		Type: schemapb.DataType_VarChar,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_StringData{
					StringData: &schemapb.StringArray{Data: []string{"A", "A", "B"}},
				},
			},
		},
	}
	s.True(isSameGroupByValue(stringField, 0, 1))  // "A" == "A"
	s.False(isSameGroupByValue(stringField, 0, 2)) // "A" != "B"

	// Test out of bounds returns false
	s.False(isSameGroupByValue(intField, 10, 20))
	s.False(isSameGroupByValue(int64Field, 10, 20))
	s.False(isSameGroupByValue(boolField, 10, 20))
	s.False(isSameGroupByValue(stringField, 10, 20))

	// Test unsupported type (Float) returns false
	floatField := &schemapb.FieldData{
		Type: schemapb.DataType_Float,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_FloatData{
					FloatData: &schemapb.FloatArray{Data: []float32{1.0, 1.0}},
				},
			},
		},
	}
	s.False(isSameGroupByValue(floatField, 0, 1)) // Float not supported
}

func (s *SearchOrderSuite) TestCompareJSONValuesBool() {
	// Test bool: false < true
	a := extractJSONValue([]byte(`{"v": false}`), "/v")
	b := extractJSONValue([]byte(`{"v": true}`), "/v")
	s.Equal(-1, compareJSONValues(a, b, true)) // false < true
	s.Equal(1, compareJSONValues(b, a, true))  // true > false

	// Test both true
	a = extractJSONValue([]byte(`{"v": true}`), "/v")
	b = extractJSONValue([]byte(`{"v": true}`), "/v")
	s.Equal(0, compareJSONValues(a, b, true)) // true == true

	// Test both false
	a = extractJSONValue([]byte(`{"v": false}`), "/v")
	b = extractJSONValue([]byte(`{"v": false}`), "/v")
	s.Equal(0, compareJSONValues(a, b, true)) // false == false
}

func (s *SearchOrderSuite) TestCompareJSONValuesMixedTypes() {
	// Number vs String - falls back to raw comparison
	// Raw: "10" vs "\"hello\"" - quote char '"' (34) < '1' (49)
	a := extractJSONValue([]byte(`{"v": 10}`), "/v")
	b := extractJSONValue([]byte(`{"v": "hello"}`), "/v")
	cmp := compareJSONValues(a, b, true)
	// String (with quotes) should sort before number due to quote ASCII
	s.Equal(1, cmp) // "10" > "\"hello\"" because '1' > '"'
}

func (s *SearchOrderSuite) TestOrderByOperatorFloatField() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7, 0.6},
			Topks:  []int64{4},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Float,
					FieldName: "rating",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_FloatData{
								FloatData: &schemapb.FloatArray{Data: []float32{3.5, 1.5, 4.5, 2.5}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "rating", Ascending: true},
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// After ascending sort: 1.5, 2.5, 3.5, 4.5
	// Original: 3.5(id=1), 1.5(id=2), 4.5(id=3), 2.5(id=4)
	// Sorted: 1.5(id=2), 2.5(id=4), 3.5(id=1), 4.5(id=3)
	expectedIds := []int64{2, 4, 1, 3}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetIntId().Data)
}

func (s *SearchOrderSuite) TestOrderByOperatorBoolField() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7, 0.6},
			Topks:  []int64{4},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Bool,
					FieldName: "active",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_BoolData{
								BoolData: &schemapb.BoolArray{Data: []bool{true, false, true, false}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "active", Ascending: true},
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// After ascending sort: false, false, true, true
	// Original: true(id=1), false(id=2), true(id=3), false(id=4)
	// Sorted (stable): false(id=2), false(id=4), true(id=1), true(id=3)
	expectedIds := []int64{2, 4, 1, 3}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetIntId().Data)
}

func (s *SearchOrderSuite) TestOrderByOperatorWithGroupByInt64() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5}},
				},
			},
			Scores: []float32{0.9, 0.85, 0.8, 0.75, 0.7},
			Topks:  []int64{5},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "price",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{30, 25, 10, 20, 15}},
							},
						},
					},
				},
			},
			// Group-by column via the plural channel (Step 3.3c.3 redo).
			// Group 100: ids [1,2], prices [30,25]
			// Group 200: ids [3], price [10]
			// Group 300: ids [4,5], prices [20,15]
			GroupByFieldValues: []*schemapb.FieldData{{
				Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{100, 100, 200, 300, 300}},
						},
					},
				},
			}},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "price", Ascending: true},
		},
		groupByFieldId: 100,
		groupSize:      2,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// After sorting groups by first row's price:
	// Group 200 (price=10) -> Group 300 (price=20) -> Group 100 (price=30)
	// Final order: [3, 4, 5, 1, 2]
	expectedIds := []int64{3, 4, 5, 1, 2}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetIntId().Data)
}

func (s *SearchOrderSuite) TestOrderByOperatorWithGroupByNoGroupValue() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7},
			Topks:  []int64{3},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "price",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{30, 10, 20}},
							},
						},
					},
				},
			},
			// No GroupByFieldValue - should fallback to regular sort
			GroupByFieldValue: nil,
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "price", Ascending: true},
		},
		groupByFieldId: 100, // Says group_by but no GroupByFieldValue
		groupSize:      2,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// Should fallback to regular sort: 10, 20, 30
	expectedIds := []int64{2, 3, 1}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetIntId().Data)
}

func (s *SearchOrderSuite) TestReorderFieldDataInt32() {
	field := &schemapb.FieldData{
		Type:      schemapb.DataType_Int32,
		FieldName: "int_field",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_IntData{
					IntData: &schemapb.IntArray{Data: []int32{10, 20, 30, 40}},
				},
			},
		},
	}

	// Reorder: [2, 0, 3, 1] means new[0]=old[2], new[1]=old[0], etc.
	indices := []int{2, 0, 3, 1}
	err := reorderFieldData(field, indices)
	s.NoError(err)

	expected := []int32{30, 10, 40, 20}
	s.Equal(expected, field.GetScalars().GetIntData().Data)
}

func (s *SearchOrderSuite) TestReorderFieldDataArray() {
	field := &schemapb.FieldData{
		Type:      schemapb.DataType_Array,
		FieldName: "array_field",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_ArrayData{
					ArrayData: &schemapb.ArrayArray{
						Data: []*schemapb.ScalarField{
							{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{1, 2}}}},
							{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{3, 4}}}},
							{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{5, 6}}}},
						},
					},
				},
			},
		},
	}

	// Reorder: [2, 0, 1]
	indices := []int{2, 0, 1}
	err := reorderFieldData(field, indices)
	s.NoError(err)

	result := field.GetScalars().GetArrayData().Data
	s.Len(result, 3)
	s.Equal([]int32{5, 6}, result[0].GetIntData().Data)
	s.Equal([]int32{1, 2}, result[1].GetIntData().Data)
	s.Equal([]int32{3, 4}, result[2].GetIntData().Data)
}

func (s *SearchOrderSuite) TestReorderFieldDataBinaryVector() {
	// 3 vectors, dim=16 (2 bytes per vector)
	field := &schemapb.FieldData{
		Type:      schemapb.DataType_BinaryVector,
		FieldName: "binary_vec",
		Field: &schemapb.FieldData_Vectors{
			Vectors: &schemapb.VectorField{
				Dim: 16,
				Data: &schemapb.VectorField_BinaryVector{
					BinaryVector: []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06}, // 3 vectors * 2 bytes
				},
			},
		},
	}

	// Reorder: [2, 0, 1]
	indices := []int{2, 0, 1}
	err := reorderFieldData(field, indices)
	s.NoError(err)

	expected := []byte{0x05, 0x06, 0x01, 0x02, 0x03, 0x04}
	s.Equal(expected, field.GetVectors().GetBinaryVector())
}

func (s *SearchOrderSuite) TestReorderFieldDataFloat16Vector() {
	// 3 vectors, dim=2 (4 bytes per vector: 2 bytes per float16 * 2 dims)
	field := &schemapb.FieldData{
		Type:      schemapb.DataType_Float16Vector,
		FieldName: "fp16_vec",
		Field: &schemapb.FieldData_Vectors{
			Vectors: &schemapb.VectorField{
				Dim: 2,
				Data: &schemapb.VectorField_Float16Vector{
					Float16Vector: []byte{
						0x01, 0x02, 0x03, 0x04, // vector 0
						0x05, 0x06, 0x07, 0x08, // vector 1
						0x09, 0x0A, 0x0B, 0x0C, // vector 2
					},
				},
			},
		},
	}

	// Reorder: [2, 0, 1]
	indices := []int{2, 0, 1}
	err := reorderFieldData(field, indices)
	s.NoError(err)

	expected := []byte{
		0x09, 0x0A, 0x0B, 0x0C, // was vector 2
		0x01, 0x02, 0x03, 0x04, // was vector 0
		0x05, 0x06, 0x07, 0x08, // was vector 1
	}
	s.Equal(expected, field.GetVectors().GetFloat16Vector())
}

func (s *SearchOrderSuite) TestReorderFieldDataBFloat16Vector() {
	// 3 vectors, dim=2 (4 bytes per vector: 2 bytes per bfloat16 * 2 dims)
	field := &schemapb.FieldData{
		Type:      schemapb.DataType_BFloat16Vector,
		FieldName: "bf16_vec",
		Field: &schemapb.FieldData_Vectors{
			Vectors: &schemapb.VectorField{
				Dim: 2,
				Data: &schemapb.VectorField_Bfloat16Vector{
					Bfloat16Vector: []byte{
						0x11, 0x12, 0x13, 0x14, // vector 0
						0x21, 0x22, 0x23, 0x24, // vector 1
						0x31, 0x32, 0x33, 0x34, // vector 2
					},
				},
			},
		},
	}

	// Reorder: [1, 2, 0]
	indices := []int{1, 2, 0}
	err := reorderFieldData(field, indices)
	s.NoError(err)

	expected := []byte{
		0x21, 0x22, 0x23, 0x24, // was vector 1
		0x31, 0x32, 0x33, 0x34, // was vector 2
		0x11, 0x12, 0x13, 0x14, // was vector 0
	}
	s.Equal(expected, field.GetVectors().GetBfloat16Vector())
}

func (s *SearchOrderSuite) TestReorderFieldDataSparseFloatVector() {
	field := &schemapb.FieldData{
		Type:      schemapb.DataType_SparseFloatVector,
		FieldName: "sparse_vec",
		Field: &schemapb.FieldData_Vectors{
			Vectors: &schemapb.VectorField{
				Dim: 100,
				Data: &schemapb.VectorField_SparseFloatVector{
					SparseFloatVector: &schemapb.SparseFloatArray{
						Contents: [][]byte{
							{0x01, 0x02}, // sparse vector 0
							{0x03, 0x04}, // sparse vector 1
							{0x05, 0x06}, // sparse vector 2
						},
					},
				},
			},
		},
	}

	// Reorder: [2, 0, 1]
	indices := []int{2, 0, 1}
	err := reorderFieldData(field, indices)
	s.NoError(err)

	result := field.GetVectors().GetSparseFloatVector().GetContents()
	s.Len(result, 3)
	s.Equal([]byte{0x05, 0x06}, result[0])
	s.Equal([]byte{0x01, 0x02}, result[1])
	s.Equal([]byte{0x03, 0x04}, result[2])
}

func (s *SearchOrderSuite) TestReorderFieldDataInt8Vector() {
	// 3 vectors, dim=4 (4 bytes per vector)
	field := &schemapb.FieldData{
		Type:      schemapb.DataType_Int8Vector,
		FieldName: "int8_vec",
		Field: &schemapb.FieldData_Vectors{
			Vectors: &schemapb.VectorField{
				Dim: 4,
				Data: &schemapb.VectorField_Int8Vector{
					Int8Vector: []byte{
						0x01, 0x02, 0x03, 0x04, // vector 0
						0x05, 0x06, 0x07, 0x08, // vector 1
						0x09, 0x0A, 0x0B, 0x0C, // vector 2
					},
				},
			},
		},
	}

	// Reorder: [2, 0, 1]
	indices := []int{2, 0, 1}
	err := reorderFieldData(field, indices)
	s.NoError(err)

	expected := []byte{
		0x09, 0x0A, 0x0B, 0x0C, // was vector 2
		0x01, 0x02, 0x03, 0x04, // was vector 0
		0x05, 0x06, 0x07, 0x08, // was vector 1
	}
	s.Equal(expected, field.GetVectors().GetInt8Vector())
}

func (s *SearchOrderSuite) TestReorderFieldDataNullableVectorCompactData() {
	indices := []int{2, 0, 1}
	expectedValidData := []bool{true, true, false}

	tests := []struct {
		name   string
		field  *schemapb.FieldData
		assert func(*schemapb.FieldData)
	}{
		{
			name: "float_vector",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_FloatVector,
				FieldName: "nullable_float_vec",
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					ValidData: []bool{true, false, true},
					Dim:       2,
					Data:      &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 5, 6}}},
				}},
			},
			assert: func(field *schemapb.FieldData) {
				s.Equal([]float32{5, 6, 1, 2}, field.GetVectors().GetFloatVector().GetData())
			},
		},
		{
			name: "binary_vector",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_BinaryVector,
				FieldName: "nullable_binary_vec",
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					ValidData: []bool{true, false, true},
					Dim:       16,
					Data:      &schemapb.VectorField_BinaryVector{BinaryVector: []byte{0x01, 0x02, 0x05, 0x06}},
				}},
			},
			assert: func(field *schemapb.FieldData) {
				s.Equal([]byte{0x05, 0x06, 0x01, 0x02}, field.GetVectors().GetBinaryVector())
			},
		},
		{
			name: "float16_vector",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_Float16Vector,
				FieldName: "nullable_float16_vec",
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					ValidData: []bool{true, false, true},
					Dim:       2,
					Data:      &schemapb.VectorField_Float16Vector{Float16Vector: []byte{0x01, 0x02, 0x03, 0x04, 0x09, 0x0A, 0x0B, 0x0C}},
				}},
			},
			assert: func(field *schemapb.FieldData) {
				s.Equal([]byte{0x09, 0x0A, 0x0B, 0x0C, 0x01, 0x02, 0x03, 0x04}, field.GetVectors().GetFloat16Vector())
			},
		},
		{
			name: "bfloat16_vector",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_BFloat16Vector,
				FieldName: "nullable_bfloat16_vec",
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					ValidData: []bool{true, false, true},
					Dim:       2,
					Data:      &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: []byte{0x11, 0x12, 0x13, 0x14, 0x31, 0x32, 0x33, 0x34}},
				}},
			},
			assert: func(field *schemapb.FieldData) {
				s.Equal([]byte{0x31, 0x32, 0x33, 0x34, 0x11, 0x12, 0x13, 0x14}, field.GetVectors().GetBfloat16Vector())
			},
		},
		{
			name: "int8_vector",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_Int8Vector,
				FieldName: "nullable_int8_vec",
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					ValidData: []bool{true, false, true},
					Dim:       4,
					Data:      &schemapb.VectorField_Int8Vector{Int8Vector: []byte{0x01, 0x02, 0x03, 0x04, 0x09, 0x0A, 0x0B, 0x0C}},
				}},
			},
			assert: func(field *schemapb.FieldData) {
				s.Equal([]byte{0x09, 0x0A, 0x0B, 0x0C, 0x01, 0x02, 0x03, 0x04}, field.GetVectors().GetInt8Vector())
			},
		},
		{
			name: "sparse_float_vector",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_SparseFloatVector,
				FieldName: "nullable_sparse_vec",
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					ValidData: []bool{true, false, true},
					Dim:       3,
					Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{
						Dim:      3,
						Contents: [][]byte{{0x01}, {0x03}},
					}},
				}},
			},
			assert: func(field *schemapb.FieldData) {
				s.Equal([][]byte{{0x03}, {0x01}}, field.GetVectors().GetSparseFloatVector().GetContents())
			},
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			err := reorderFieldData(tt.field, indices)
			s.NoError(err)
			s.Equal(expectedValidData, typeutil.GetFieldDataValidData(tt.field))
			tt.assert(tt.field)
		})
	}
}

func (s *SearchOrderSuite) TestReorderFieldDataNullableVectorAllNullCompactData() {
	indices := []int{1, 0}
	expectedValidData := []bool{false, false}

	tests := []struct {
		name   string
		field  *schemapb.FieldData
		assert func(*schemapb.FieldData)
	}{
		{
			name: "float_vector",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_FloatVector,
				FieldName: "nullable_float_vec",
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					ValidData: []bool{false, false},
					Dim:       2,
					Data:      &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{}},
				}},
			},
			assert: func(field *schemapb.FieldData) {
				s.Empty(field.GetVectors().GetFloatVector().GetData())
			},
		},
		{
			name: "binary_vector",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_BinaryVector,
				FieldName: "nullable_binary_vec",
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					ValidData: []bool{false, false},
					Dim:       16,
					Data:      &schemapb.VectorField_BinaryVector{},
				}},
			},
			assert: func(field *schemapb.FieldData) {
				s.Empty(field.GetVectors().GetBinaryVector())
			},
		},
		{
			name: "float16_vector",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_Float16Vector,
				FieldName: "nullable_float16_vec",
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					ValidData: []bool{false, false},
					Dim:       2,
					Data:      &schemapb.VectorField_Float16Vector{},
				}},
			},
			assert: func(field *schemapb.FieldData) {
				s.Empty(field.GetVectors().GetFloat16Vector())
			},
		},
		{
			name: "bfloat16_vector",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_BFloat16Vector,
				FieldName: "nullable_bfloat16_vec",
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					ValidData: []bool{false, false},
					Dim:       2,
					Data:      &schemapb.VectorField_Bfloat16Vector{},
				}},
			},
			assert: func(field *schemapb.FieldData) {
				s.Empty(field.GetVectors().GetBfloat16Vector())
			},
		},
		{
			name: "int8_vector",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_Int8Vector,
				FieldName: "nullable_int8_vec",
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					ValidData: []bool{false, false},
					Dim:       4,
					Data:      &schemapb.VectorField_Int8Vector{},
				}},
			},
			assert: func(field *schemapb.FieldData) {
				s.Empty(field.GetVectors().GetInt8Vector())
			},
		},
		{
			name: "sparse_float_vector",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_SparseFloatVector,
				FieldName: "nullable_sparse_vec",
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					ValidData: []bool{false, false},
					Dim:       3,
					Data:      &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{Dim: 3}},
				}},
			},
			assert: func(field *schemapb.FieldData) {
				s.Empty(field.GetVectors().GetSparseFloatVector().GetContents())
			},
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			err := reorderFieldData(tt.field, indices)
			s.NoError(err)
			s.Equal(expectedValidData, typeutil.GetFieldDataValidData(tt.field))
			tt.assert(tt.field)
		})
	}
}

func (s *SearchOrderSuite) TestReorderFieldDataWithValidData() {
	field := &schemapb.FieldData{
		Type:      schemapb.DataType_Int64,
		FieldName: "nullable_field",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{true, false, true}, // index 1 is null
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: []int64{10, 20, 30}},
				},
			},
		},
	}

	// Reorder: [2, 0, 1]
	indices := []int{2, 0, 1}
	err := reorderFieldData(field, indices)
	s.NoError(err)

	expectedData := []int64{30, 10, 20}
	expectedValid := []bool{true, true, false} // null moves to index 2
	s.Equal(expectedData, field.GetScalars().GetLongData().Data)
	s.Equal(expectedValid, typeutil.GetFieldDataValidData(field))
}

func (s *SearchOrderSuite) TestOrderByOperatorInt32Field() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7, 0.6},
			Topks:  []int64{4},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int32,
					FieldName: "count",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_IntData{
								IntData: &schemapb.IntArray{Data: []int32{30, 10, 40, 20}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "count", Ascending: true},
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// After ascending sort: 10, 20, 30, 40
	expectedIds := []int64{2, 4, 1, 3}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetIntId().Data)

	expectedCounts := []int32{10, 20, 30, 40}
	s.Equal(expectedCounts, sortedResult.Results.FieldsData[0].GetScalars().GetIntData().Data)
}

func (s *SearchOrderSuite) TestOrderByOperatorDoubleField() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7},
			Topks:  []int64{3},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Double,
					FieldName: "value",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_DoubleData{
								DoubleData: &schemapb.DoubleArray{Data: []float64{3.14, 1.41, 2.72}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "value", Ascending: true},
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// After ascending sort: 1.41, 2.72, 3.14
	expectedIds := []int64{2, 3, 1}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetIntId().Data)

	expectedValues := []float64{1.41, 2.72, 3.14}
	s.Equal(expectedValues, sortedResult.Results.FieldsData[0].GetScalars().GetDoubleData().Data)
}

func (s *SearchOrderSuite) TestOrderByOperatorVarCharField() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7},
			Topks:  []int64{3},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_VarChar,
					FieldName: "name",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_StringData{
								StringData: &schemapb.StringArray{Data: []string{"charlie", "alice", "bob"}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "name", Ascending: true},
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// After ascending sort: alice, bob, charlie
	expectedIds := []int64{2, 3, 1}
	s.Equal(expectedIds, sortedResult.Results.Ids.GetIntId().Data)

	expectedNames := []string{"alice", "bob", "charlie"}
	s.Equal(expectedNames, sortedResult.Results.FieldsData[0].GetScalars().GetStringData().Data)
}

func (s *SearchOrderSuite) TestCompareNulls() {
	// Empty ValidData - should return (0, false)
	cmp, handled := compareNulls(nil, 0, 1, true)
	s.Equal(0, cmp)
	s.False(handled)

	cmp, handled = compareNulls([]bool{}, 0, 1, true)
	s.Equal(0, cmp)
	s.False(handled)

	// Both non-null - should return (0, false)
	validData := []bool{true, true, true}
	cmp, handled = compareNulls(validData, 0, 1, true)
	s.Equal(0, cmp)
	s.False(handled)

	// First is null, second is not - should return (-1, true) (nulls first)
	validData = []bool{false, true, true}
	cmp, handled = compareNulls(validData, 0, 1, true)
	s.Equal(-1, cmp)
	s.True(handled)

	// First is not null, second is null - should return (1, true)
	cmp, handled = compareNulls(validData, 1, 0, true)
	s.Equal(1, cmp)
	s.True(handled)

	// Nulls last reverses the null/non-null ordering.
	cmp, handled = compareNulls(validData, 0, 1, false)
	s.Equal(1, cmp)
	s.True(handled)
	cmp, handled = compareNulls(validData, 1, 0, false)
	s.Equal(-1, cmp)
	s.True(handled)

	// Both are null - should return (0, true)
	validData = []bool{false, false, true}
	cmp, handled = compareNulls(validData, 0, 1, true)
	s.Equal(0, cmp)
	s.True(handled)
}

func (s *SearchOrderSuite) TestBuildJSONValueCache() {
	jsonField := &schemapb.FieldData{
		Type:      schemapb.DataType_JSON,
		FieldName: "metadata",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_JsonData{
					JsonData: &schemapb.JSONArray{
						Data: [][]byte{
							[]byte(`{"score": 100}`),
							[]byte(`{"score": 200}`),
							[]byte(`{"score": 150}`),
						},
					},
				},
			},
		},
	}

	fieldMap := map[string]*schemapb.FieldData{
		"metadata": jsonField,
	}
	orderByFields := []OrderByField{
		{FieldName: "metadata", JSONPath: "/score"},
	}

	cache := buildJSONValueCache(fieldMap, orderByFields, []int{0, 1, 2})

	// Verify cache contains extracted values
	val0 := cache.getCachedJSONValue("metadata", "/score", 0)
	s.True(val0.Exists())
	s.Equal(float64(100), val0.Float())

	val1 := cache.getCachedJSONValue("metadata", "/score", 1)
	s.True(val1.Exists())
	s.Equal(float64(200), val1.Float())

	val2 := cache.getCachedJSONValue("metadata", "/score", 2)
	s.True(val2.Exists())
	s.Equal(float64(150), val2.Float())

	// Non-existent field/path returns empty result
	valMissing := cache.getCachedJSONValue("nonexistent", "/score", 0)
	s.False(valMissing.Exists())

	valMissingPath := cache.getCachedJSONValue("metadata", "/nonexistent", 0)
	s.False(valMissingPath.Exists())

	// Out of bounds index returns empty result
	valOOB := cache.getCachedJSONValue("metadata", "/score", 100)
	s.False(valOOB.Exists())
}

func (s *SearchOrderSuite) TestBuildJSONValueCacheSkipsNonJSON() {
	intField := &schemapb.FieldData{
		Type:      schemapb.DataType_Int64,
		FieldName: "age",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: []int64{10, 20, 30}},
				},
			},
		},
	}

	fieldMap := map[string]*schemapb.FieldData{
		"age": intField,
	}
	orderByFields := []OrderByField{
		{FieldName: "age", JSONPath: ""}, // No JSON path, should be skipped
	}

	cache := buildJSONValueCache(fieldMap, orderByFields, []int{0, 1, 2})
	s.Empty(cache) // No entries should be cached for non-JSON fields
}

func (s *SearchOrderSuite) TestCompareOrderByFieldNullableJSON() {
	jsonField := &schemapb.FieldData{
		Type:      schemapb.DataType_JSON,
		FieldName: "metadata",
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				ValidData: []bool{true, false, true}, // Index 1 is null
				Data: &schemapb.ScalarField_JsonData{
					JsonData: &schemapb.JSONArray{
						Data: [][]byte{
							[]byte(`{"score": 100}`),
							[]byte(`{"score": 200}`),
							[]byte(`{"score": 150}`),
						},
					},
				},
			},
		},
	}

	fieldMap := map[string]*schemapb.FieldData{
		"metadata": jsonField,
	}
	orderBy := OrderByField{FieldName: "metadata", JSONPath: "/score", Ascending: true, NullsFirst: true}
	cache := buildJSONValueCache(fieldMap, []OrderByField{orderBy}, []int{0, 1, 2})

	// null vs non-null: null should come first
	cmp, err := compareOrderByField(jsonField, orderBy, 1, 0, cache)
	s.NoError(err)
	s.Equal(-1, cmp) // null < 100

	cmp, err = compareOrderByField(jsonField, orderBy, 0, 1, cache)
	s.NoError(err)
	s.Equal(1, cmp) // 100 > null

	// non-null vs non-null: normal comparison
	cmp, err = compareOrderByField(jsonField, orderBy, 0, 2, cache)
	s.NoError(err)
	s.Equal(-1, cmp) // 100 < 150

	cmp, err = compareOrderByField(jsonField, orderBy, 2, 0, cache)
	s.NoError(err)
	s.Equal(1, cmp) // 150 > 100
}

func (s *SearchOrderSuite) TestReorderFieldDataTimestamptzGeometryText() {
	indices := []int{2, 0, 1}

	tests := []struct {
		name   string
		field  *schemapb.FieldData
		assert func(*schemapb.FieldData)
	}{
		{
			name: "timestamptz",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_Timestamptz,
				FieldName: "created_at_tz",
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_TimestamptzData{
						TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{100, 200, 300}},
					},
				}},
			},
			assert: func(f *schemapb.FieldData) {
				s.Equal([]int64{300, 100, 200}, f.GetScalars().GetTimestamptzData().GetData())
				s.Empty(typeutil.GetFieldDataValidData(f))
			},
		},
		{
			name: "nullable_timestamptz",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_Timestamptz,
				FieldName: "updated_at_tz",
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					ValidData: []bool{true, false, true}, // index 1 is null
					Data: &schemapb.ScalarField_TimestamptzData{
						TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{100, 0, 300}},
					},
				}},
			},
			assert: func(f *schemapb.FieldData) {
				s.Equal([]int64{300, 100, 0}, f.GetScalars().GetTimestamptzData().GetData())
				s.Equal([]bool{true, true, false}, typeutil.GetFieldDataValidData(f))
			},
		},
		{
			name: "text",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_Text,
				FieldName: "doc",
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{Data: []string{"a", "b", "c"}},
					},
				}},
			},
			assert: func(f *schemapb.FieldData) {
				s.Equal([]string{"c", "a", "b"}, f.GetScalars().GetStringData().GetData())
			},
		},
		{
			name: "geometry_wkb",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_Geometry,
				FieldName: "location",
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_GeometryData{
						GeometryData: &schemapb.GeometryArray{Data: [][]byte{{0x01}, {0x02}, {0x03}}},
					},
				}},
			},
			assert: func(f *schemapb.FieldData) {
				s.Equal([][]byte{{0x03}, {0x01}, {0x02}}, f.GetScalars().GetGeometryData().GetData())
			},
		},
		{
			name: "geometry_wkt",
			field: &schemapb.FieldData{
				Type:      schemapb.DataType_Geometry,
				FieldName: "location",
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_GeometryWktData{
						GeometryWktData: &schemapb.GeometryWktArray{Data: []string{"POINT (1 1)", "POINT (2 2)", "POINT (3 3)"}},
					},
				}},
			},
			assert: func(f *schemapb.FieldData) {
				s.Equal([]string{"POINT (3 3)", "POINT (1 1)", "POINT (2 2)"}, f.GetScalars().GetGeometryWktData().GetData())
			},
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			s.NoError(reorderFieldData(tt.field, indices))
			tt.assert(tt.field)
		})
	}
}

func (s *SearchOrderSuite) TestReorderFieldDataTimestamptzGeometryTextOutOfBounds() {
	oob := []int{0, 5}

	fields := []*schemapb.FieldData{
		{
			Type:      schemapb.DataType_Timestamptz,
			FieldName: "ts",
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_TimestamptzData{
					TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{100, 200}},
				},
			}},
		},
		{
			Type:      schemapb.DataType_Text,
			FieldName: "doc",
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_StringData{
					StringData: &schemapb.StringArray{Data: []string{"a", "b"}},
				},
			}},
		},
		{
			Type:      schemapb.DataType_Geometry,
			FieldName: "wkb",
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_GeometryData{
					GeometryData: &schemapb.GeometryArray{Data: [][]byte{{0x01}, {0x02}}},
				},
			}},
		},
		{
			Type:      schemapb.DataType_Geometry,
			FieldName: "wkt",
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_GeometryWktData{
					GeometryWktData: &schemapb.GeometryWktArray{Data: []string{"POINT (1 1)", "POINT (2 2)"}},
				},
			}},
		},
	}

	for _, field := range fields {
		err := reorderFieldData(field, oob)
		s.Error(err, field.GetFieldName())
		s.Contains(err.Error(), "out of bounds", field.GetFieldName())
	}
}

func (s *SearchOrderSuite) TestOrderByOperatorReturnsTimestamptzField() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}},
				},
			},
			Scores: []float32{0.9, 0.8, 0.7, 0.6},
			Topks:  []int64{4},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "id",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}},
							},
						},
					},
				},
				{
					Type:      schemapb.DataType_Timestamptz,
					FieldName: "created_at_tz",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							ValidData: []bool{true, false, true, true}, // id 2 is null
							Data: &schemapb.ScalarField_TimestamptzData{
								TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{1000, 0, 3000, 4000}},
							},
						},
					},
				},
			},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "id", Ascending: false},
		},
		groupByFieldId: -1,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	s.Equal([]int64{4, 3, 2, 1}, sortedResult.Results.Ids.GetIntId().Data)
	s.Equal([]float32{0.6, 0.7, 0.8, 0.9}, sortedResult.Results.Scores)

	tsField := sortedResult.Results.FieldsData[1]
	s.Equal([]int64{4000, 3000, 0, 1000}, tsField.GetScalars().GetTimestamptzData().Data)
	s.Equal([]bool{true, true, false, true}, typeutil.GetFieldDataValidData(tsField))
}

func (s *SearchOrderSuite) TestOrderByOperatorWithGroupByTimestamptz() {
	result := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5}},
				},
			},
			Scores: []float32{0.9, 0.85, 0.8, 0.75, 0.7},
			Topks:  []int64{5},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "price",
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{30, 25, 10, 20, 15}},
							},
						},
					},
				},
			},
			// Group 1000: ids [1,2], prices [30,25]
			// Group 2000: ids [3], price [10]
			// Group 3000: ids [4,5], prices [20,15]
			GroupByFieldValues: []*schemapb.FieldData{{
				Type: schemapb.DataType_Timestamptz,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_TimestamptzData{
							TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{1000, 1000, 2000, 3000, 3000}},
						},
					},
				},
			}},
		},
	}

	op := &orderByOperator{
		orderByFields: []OrderByField{
			{FieldName: "price", Ascending: true},
		},
		groupByFieldId: 100,
		groupSize:      2,
	}

	outputs, err := op.run(context.Background(), result)
	s.NoError(err)
	sortedResult := outputs

	// Groups sorted by their first row's price: 2000 (10) -> 3000 (20) -> 1000 (30).
	// Rows of one group stay together; treating every row as its own group
	// would give [3, 5, 4, 2, 1] instead.
	s.Equal([]int64{3, 4, 5, 1, 2}, sortedResult.Results.Ids.GetIntId().Data)
	s.Equal([]int64{2000, 3000, 3000, 1000, 1000},
		sortedResult.Results.GroupByFieldValues[0].GetScalars().GetTimestamptzData().Data)
}

func (s *SearchOrderSuite) TestOrderByOperatorPaginatesNullGroupSeparately() {
	tests := []struct {
		dataType schemapb.DataType
		zero     any
	}{
		{schemapb.DataType_Bool, false},
		{schemapb.DataType_Int8, int32(0)},
		{schemapb.DataType_Int16, int32(0)},
		{schemapb.DataType_Int32, int32(0)},
		{schemapb.DataType_Int64, int64(0)},
		{schemapb.DataType_Timestamptz, int64(0)},
		{schemapb.DataType_VarChar, ""},
	}
	for _, tt := range tests {
		s.Run(tt.dataType.String(), func() {
			groups, err := typeutil.NewFieldDataBuilder(tt.dataType, true, 3)
			s.Require().NoError(err)
			// The reducer emits two NULL rows followed by a valid zero-valued group.
			groupValues := groups.Add(nil).Add(nil).Add(tt.zero).Build()
			ids := []int64{1, 2, 3}
			result := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{
				Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: ids},
				}},
				Scores: []float32{0.9, 0.8, 0.7},
				Topks:  []int64{3},
				FieldsData: []*schemapb.FieldData{{
					Type:      schemapb.DataType_Int64,
					FieldName: "id",
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids}},
					}},
				}},
				GroupByFieldValues: []*schemapb.FieldData{groupValues},
			}}

			op := &orderByOperator{
				orderByFields:  []OrderByField{{FieldName: "id", Ascending: true}},
				groupByFieldId: 100,
				groupSize:      2,
				offset:         1,
				limit:          1,
			}
			outputs, err := op.run(context.Background(), result)
			s.Require().NoError(err)
			page := outputs.GetResults()
			s.Equal([]int64{3}, page.GetIds().GetIntId().GetData())
			s.Equal([]int64{1}, page.GetTopks())
			s.Equal([]bool{true}, typeutil.GetFieldDataValidData(page.GetGroupByFieldValues()[0]))
		})
	}
}

func (s *SearchOrderSuite) TestReorderFieldDataUnhandledType() {
	// Create a field with an unhandled type (None type is not handled)
	field := &schemapb.FieldData{
		Type:      schemapb.DataType_None,
		FieldName: "unknown",
	}

	indices := []int{0, 1, 2}
	err := reorderFieldData(field, indices)
	s.Error(err)
	s.Contains(err.Error(), "unhandled data type")
}

func (s *SearchOrderSuite) TestPickFieldDataWithNullableSparseVector() {
	// Scenario: Search returns IDs [3, 1, 2], but Query returns them in order [1, 2, 3]
	// with a nullable sparse vector where row 1 (middle) is null.
	// PickFieldData should correctly reorder the data to match search result order.

	// Search result IDs (the order we want)
	searchIDs := &schemapb.IDs{
		IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{
				Data: []int64{3, 1, 2}, // Want this order in final result
			},
		},
	}

	// Query returns data in different order: [1, 2, 3]
	// pkOffset maps each PK to its position in the query result
	pkOffset := map[any]int{
		int64(1): 0, // PK 1 is at index 0 in query result
		int64(2): 1, // PK 2 is at index 1 in query result
		int64(3): 2, // PK 3 is at index 2 in query result
	}

	// Create sparse vector data for 3 rows, but row index 1 (PK=2) is null
	// ValidData: [true, false, true] means row 0 and 2 have data, row 1 is null
	// Contents only has 2 entries (for the non-null rows)
	sparseContent0, _ := testutils.GenerateSparseFloatVectorsData(1)
	sparseContent2, _ := testutils.GenerateSparseFloatVectorsData(1)

	queryFields := []*schemapb.FieldData{
		{
			Type:      schemapb.DataType_Int64,
			FieldName: "pk",
			FieldId:   100,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{
							Data: []int64{1, 2, 3}, // Query result order
						},
					},
				},
			},
		},
		{
			Type:      schemapb.DataType_SparseFloatVector,
			FieldName: "sparse_vec",
			FieldId:   101,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					ValidData: []bool{true, false, true}, // Row 1 is null
					Dim:       700,
					Data: &schemapb.VectorField_SparseFloatVector{
						SparseFloatVector: &schemapb.SparseFloatArray{
							Dim:      700,
							Contents: [][]byte{sparseContent0[0], sparseContent2[0]}, // Only 2 entries for non-null rows
						},
					},
				},
			},
		},
	}

	// Call PickFieldData - this should NOT panic
	result, err := PickFieldData(searchIDs, pkOffset, queryFields, nil, 12345)
	s.NoError(err)
	s.NotNil(result)
	s.Len(result, 2)

	// Verify PK field is reordered correctly: [3, 1, 2]
	pkData := result[0].GetScalars().GetLongData().GetData()
	s.Equal([]int64{3, 1, 2}, pkData)

	// Verify sparse vector ValidData is reordered correctly
	// Original ValidData: [true, false, true] for rows [1, 2, 3]
	// After reorder to [3, 1, 2]: ValidData should be [true, true, false]
	sparseValidData := typeutil.GetFieldDataValidData(result[1])
	s.Equal([]bool{true, true, false}, sparseValidData)

	// Verify sparse vector Contents has correct number of entries (2 non-null values)
	sparseContents := result[1].GetVectors().GetSparseFloatVector().GetContents()
	s.Len(sparseContents, 2)
}

func (s *SearchOrderSuite) TestPickFieldDataWithAllNullSparseVector() {
	searchIDs := &schemapb.IDs{
		IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{
				Data: []int64{2, 1},
			},
		},
	}

	pkOffset := map[any]int{
		int64(1): 0,
		int64(2): 1,
	}

	queryFields := []*schemapb.FieldData{
		{
			Type:      schemapb.DataType_Int64,
			FieldName: "pk",
			FieldId:   100,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{
							Data: []int64{1, 2},
						},
					},
				},
			},
		},
		{
			Type:      schemapb.DataType_SparseFloatVector,
			FieldName: "sparse_vec",
			FieldId:   101,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					ValidData: []bool{false, false}, // All null
					Dim:       700,
					Data: &schemapb.VectorField_SparseFloatVector{
						SparseFloatVector: &schemapb.SparseFloatArray{
							Dim:      700,
							Contents: [][]byte{}, // Empty - all null
						},
					},
				},
			},
		},
	}

	result, err := PickFieldData(searchIDs, pkOffset, queryFields, nil, 12345)
	s.NoError(err)
	s.NotNil(result)

	// All should still be null after reorder
	sparseValidData := typeutil.GetFieldDataValidData(result[1])
	s.Equal([]bool{false, false}, sparseValidData)
	s.Len(result[1].GetVectors().GetSparseFloatVector().GetContents(), 0)
}

func (s *SearchOrderSuite) TestPickFieldDataWithNullableSparseVectorMissingValidData() {
	searchIDs := &schemapb.IDs{
		IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{Data: []int64{2, 1}},
		},
	}
	pkOffset := map[any]int{
		int64(1): 0,
		int64(2): 1,
	}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "pk",
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
			},
			{
				FieldID:  101,
				Name:     "sparse_vec",
				DataType: schemapb.DataType_SparseFloatVector,
				Nullable: true,
			},
		},
	}
	queryFields := []*schemapb.FieldData{
		{
			Type:      schemapb.DataType_Int64,
			FieldName: "pk",
			FieldId:   100,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{Data: []int64{1, 2}},
					},
				},
			},
		},
		{
			Type:      schemapb.DataType_SparseFloatVector,
			FieldName: "sparse_vec",
			FieldId:   101,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					Data: &schemapb.VectorField_SparseFloatVector{
						SparseFloatVector: &schemapb.SparseFloatArray{},
					},
				},
			},
		},
	}

	result, err := PickFieldData(searchIDs, pkOffset, queryFields, schema, 12345)
	s.NoError(err)
	s.Equal([]int64{2, 1}, result[0].GetScalars().GetLongData().GetData())
	s.Equal([]bool{false, false}, typeutil.GetFieldDataValidData(result[1]))
	s.Empty(result[1].GetVectors().GetSparseFloatVector().GetContents())
}
