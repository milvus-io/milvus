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

package storage

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestLogicalQueryResultBytes(t *testing.T) {
	column := &schemapb.FieldData{
		Type: schemapb.DataType_Int64,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: make([]int64, 100)}},
		}},
	}
	result := &milvuspb.QueryResults{FieldsData: []*schemapb.FieldData{column}}
	bytes, err := LogicalQueryResultBytes(result, nil)
	require.NoError(t, err)
	require.EqualValues(t, 800, bytes)

	column.ValidData = []bool{true, false, true}
	column.GetScalars().GetLongData().Data = []int64{7, 999, 42}
	text := &schemapb.FieldData{
		Type:      schemapb.DataType_VarChar,
		ValidData: []bool{true, false, true},
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"hello", "雪"}}},
		}},
	}
	result.FieldsData = []*schemapb.FieldData{column, text}
	result.ElementIndices = []*milvuspb.ElementIndices{{Indices: &schemapb.LongArray{Data: []int64{0, 2}}}}
	bytes, err = LogicalQueryResultBytes(result, nil)
	require.NoError(t, err)
	require.EqualValues(t, 40, bytes)

	text.Type = schemapb.DataType_Timestamptz
	text.GetScalars().GetStringData().Data = []string{"2026-11-24T21:01:00+08:00", "2026-11-24T21:01:00.123456+08:00"}
	bytes, err = LogicalQueryResultBytes(&milvuspb.QueryResults{FieldsData: []*schemapb.FieldData{text}}, nil)
	require.NoError(t, err)
	require.EqualValues(t, 16, bytes)
}

func TestLogicalSearchResultBytes(t *testing.T) {
	result := &schemapb.SearchResultData{
		Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{91}}}},
		Scores: []float32{0.9},
		FieldsData: []*schemapb.FieldData{{
			Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{7}}},
			}},
		}},
		AggBuckets: []*schemapb.AggBucket{{
			Count: 2,
			Key:   []*schemapb.BucketKeyEntry{{Value: &schemapb.BucketKeyEntry_StringVal{StringVal: "雪"}}},
			Metrics: map[string]*schemapb.MetricValue{
				"average": {Value: &schemapb.MetricValue_DoubleVal{DoubleVal: 3}},
				"unset":   nil,
			},
			Hits: []*schemapb.AggHit{{
				Pk:    &schemapb.AggHit_StrPk{StrPk: "pk"},
				Score: 0.6,
			}},
		}},
		OutputFields: []string{"a"},
		Topks:        []int64{1},
	}
	bytes, err := LogicalSearchResultBytes(result, nil)
	require.NoError(t, err)
	require.EqualValues(t, 45, bytes)

	bytes, err = LogicalSearchResultBytes(nil, nil)
	require.NoError(t, err)
	require.Zero(t, bytes)
}

func TestLogicalSearchResultBytesAggregationIntegerWidths(t *testing.T) {
	const fieldID = 101
	for _, tc := range []struct {
		kind  schemapb.DataType
		value any
		width uint64
	}{
		{schemapb.DataType_Int8, int32(7), 1},
		{schemapb.DataType_Int16, int32(7), 2},
		{schemapb.DataType_Int32, int32(7), 4},
		{schemapb.DataType_Int64, int64(7), 8},
	} {
		t.Run(tc.kind.String(), func(t *testing.T) {
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: fieldID, DataType: tc.kind}}}
			measure := func(result *schemapb.SearchResultData) uint64 {
				t.Helper()
				size, err := LogicalSearchResultBytes(result, schema)
				require.NoError(t, err)
				return size
			}

			builder, err := typeutil.NewFieldDataBuilder(tc.kind, false, 1)
			require.NoError(t, err)
			projected := builder.Add(tc.value).Build()
			projected.FieldId = fieldID
			projection := &schemapb.SearchResultData{FieldsData: []*schemapb.FieldData{projected}}
			assert.Equal(t, tc.width, measure(projection), "projection")

			key := &schemapb.BucketKeyEntry{FieldId: fieldID}
			field := &schemapb.AggHitField{FieldId: fieldID}
			bucket := &schemapb.AggBucket{
				Count: 1,
				Key:   []*schemapb.BucketKeyEntry{key},
				Metrics: map[string]*schemapb.MetricValue{
					"count": {Value: &schemapb.MetricValue_IntVal{IntVal: 1}},
				},
				Hits: []*schemapb.AggHit{{
					Pk:     &schemapb.AggHit_IntPk{IntPk: 99},
					Fields: []*schemapb.AggHitField{field},
				}},
			}
			result := &schemapb.SearchResultData{
				AggBuckets: []*schemapb.AggBucket{{Count: 1, SubGroups: []*schemapb.AggBucket{bucket}}},
			}
			withoutValues := measure(result)
			assert.EqualValues(t, 8+8+8+8+4, withoutValues, "two bucket counts, metric, hit ID and score")
			key.Value = &schemapb.BucketKeyEntry_IntVal{IntVal: 7}
			withKey := measure(result)
			assert.Equal(t, tc.width, withKey-withoutValues, "bucket key")

			field.Value = &schemapb.AggHitField_IntVal{IntVal: 7}
			assert.Equal(t, tc.width, measure(result)-withKey, "top_hits field")

			untyped, err := LogicalSearchResultBytes(result, nil)
			require.NoError(t, err)
			assert.Equal(t, withoutValues+8+8, untyped, "integer key and hit field without a schema")
		})
	}
}
