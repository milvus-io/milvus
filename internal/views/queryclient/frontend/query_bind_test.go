// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package frontend

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestTranslateOrderByFieldsCompletesGroupOrder(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 201, Name: "region", DataType: schemapb.DataType_Int64},
		{FieldID: 202, Name: "event_time", DataType: schemapb.DataType_Timestamptz},
	}}
	fields, err := translateOrderByFields(
		[]string{"region:desc:nulls_last"}, []int64{201, 202}, schema)
	require.NoError(t, err)
	require.Len(t, fields, 2)
	assert.Equal(t, int64(201), fields[0].GetFieldId())
	assert.False(t, fields[0].GetAscending())
	assert.False(t, fields[0].GetNullsFirst())
	assert.Equal(t, int64(202), fields[1].GetFieldId())
	assert.True(t, fields[1].GetAscending())
	assert.False(t, fields[1].GetNullsFirst())

	fields, err = translateOrderByFields(nil, []int64{201, 202}, schema)
	require.NoError(t, err)
	assert.Empty(t, fields)
}

func Test_translateToOutputFieldIDs(t *testing.T) {
	type testCases struct {
		name          string
		outputFields  []string
		schema        *schemapb.CollectionSchema
		expectedError bool
		expectedIDs   []int64
	}

	cases := []testCases{
		{
			name:         "empty output fields",
			outputFields: []string{},
			schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: common.RowIDField,
						Name:    common.RowIDFieldName,
					},
					{
						FieldID:      100,
						Name:         "ID",
						IsPrimaryKey: true,
					},
					{
						FieldID: 101,
						Name:    "Vector",
					},
				},
			},
			expectedError: false,
			expectedIDs:   []int64{100},
		},
		{
			name:         "nil output fields",
			outputFields: nil,
			schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: common.RowIDField,
						Name:    common.RowIDFieldName,
					},
					{
						FieldID:      100,
						Name:         "ID",
						IsPrimaryKey: true,
					},
					{
						FieldID: 101,
						Name:    "Vector",
					},
				},
			},
			expectedError: false,
			expectedIDs:   []int64{100},
		},
		{
			name:         "full list",
			outputFields: []string{"ID", "Vector"},
			schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: common.RowIDField,
						Name:    common.RowIDFieldName,
					},
					{
						FieldID:      100,
						Name:         "ID",
						IsPrimaryKey: true,
					},
					{
						FieldID: 101,
						Name:    "Vector",
					},
				},
			},
			expectedError: false,
			expectedIDs:   []int64{100, 101},
		},
		{
			name:         "vector only",
			outputFields: []string{"Vector"},
			schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: common.RowIDField,
						Name:    common.RowIDFieldName,
					},
					{
						FieldID:      100,
						Name:         "ID",
						IsPrimaryKey: true,
					},
					{
						FieldID: 101,
						Name:    "Vector",
					},
				},
			},
			expectedError: false,
			expectedIDs:   []int64{101, 100},
		},
		{
			name:         "with field not exist",
			outputFields: []string{"ID", "Vector", "Extra"},
			schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: common.RowIDField,
						Name:    common.RowIDFieldName,
					},
					{
						FieldID:      100,
						Name:         "ID",
						IsPrimaryKey: true,
					},
					{
						FieldID: 101,
						Name:    "Vector",
					},
				},
			},
			expectedError: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ids, err := translateToOutputFieldIDs(tc.outputFields, tc.schema)
			if tc.expectedError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				require.Equal(t, len(tc.expectedIDs), len(ids))
				for idx, expectedID := range tc.expectedIDs {
					assert.Equal(t, expectedID, ids[idx])
				}
			}
		})
	}
}

func TestQueryParams(t *testing.T) {
	t.Run("test parseQueryParams", func(t *testing.T) {
		tests := []struct {
			description string

			inKey   []string
			inValue []string

			expectErr bool
			outLimit  int64
			outOffset int64
		}{
			{"empty input", []string{}, []string{}, false, typeutil.Unlimited, 0},
			{"valid limit=1", []string{LimitKey}, []string{"1"}, false, 1, 0},
			{"valid limit=1, offset=2", []string{LimitKey, OffsetKey}, []string{"1", "2"}, false, 1, 2},
			{"valid no limit, offset=2", []string{OffsetKey}, []string{"2"}, false, typeutil.Unlimited, 0},
			{"invalid limit str", []string{LimitKey}, []string{"a"}, true, 0, 0},
			{"invalid limit zero", []string{LimitKey}, []string{"0"}, true, 0, 0},
			{"invalid limit negative", []string{LimitKey}, []string{"-1"}, true, 0, 0},
			{"invalid limit 16385", []string{LimitKey}, []string{"16385"}, true, 0, 0},
			{"invalid offset negative", []string{LimitKey, OffsetKey}, []string{"1", "-1"}, true, 0, 0},
			{"invalid offset 16385", []string{LimitKey, OffsetKey}, []string{"1", "16385"}, true, 0, 0},
			{"invalid limit=16384 offset=16384", []string{LimitKey, OffsetKey}, []string{"16384", "16384"}, true, 0, 0},
		}

		for _, test := range tests {
			t.Run(test.description, func(t *testing.T) {
				var inParams []*commonpb.KeyValuePair
				for i := range test.inKey {
					inParams = append(inParams, &commonpb.KeyValuePair{
						Key:   test.inKey[i],
						Value: test.inValue[i],
					})
				}
				ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
				if test.expectErr {
					assert.Error(t, err)
					assert.Empty(t, ret)
				} else {
					assert.NoError(t, err)
					assert.Equal(t, test.outLimit, ret.limit)
					assert.Equal(t, test.outOffset, ret.offset)
				}
			})
		}
	})

	t.Run("test parseQueryParams for reduce type", func(t *testing.T) {
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "True",
			})
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "True",
			})
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.NoError(t, err)
			assert.Equal(t, reduce.IReduceInOrderForBest, ret.reduceType)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "True",
			})
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "TrueXXXX",
			})
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.Error(t, err)
			assert.Nil(t, ret)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "TrueXXXXX",
			})
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "True",
			})
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.Error(t, err)
			assert.Nil(t, ret)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "True",
			})
			// when not setting iterator tag, ignore reduce_stop_for_best
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.NoError(t, err)
			assert.Equal(t, reduce.IReduceNoOrder, ret.reduceType)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "True",
			})
			// when not setting reduce_stop_for_best tag, reduce by keep results in order
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.NoError(t, err)
			assert.Equal(t, reduce.IReduceInOrder, ret.reduceType)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "False",
			})
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "True",
			})
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.NoError(t, err)
			assert.Equal(t, reduce.IReduceInOrder, ret.reduceType)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "False",
			})
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "False",
			})
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.NoError(t, err)
			assert.Equal(t, reduce.IReduceNoOrder, ret.reduceType)
		}
	})

	t.Run("test parseQueryParams for query iterator cursor", func(t *testing.T) {
		params := []*commonpb.KeyValuePair{
			{Key: IteratorField, Value: "true"},
			{Key: QueryIterLastPKKey, Value: "7"},
			{Key: QueryIterLastOffsetKey, Value: "2"},
		}
		ret, err := parseQueryParams(params, false, schemapb.DataType_Int64)
		require.NoError(t, err)
		require.NotNil(t, ret.queryIteratorCursor)
		require.NotNil(t, ret.queryIteratorCursor.LastIntPk)
		assert.EqualValues(t, 7, ret.queryIteratorCursor.GetLastIntPk())
		assert.EqualValues(t, 2, ret.queryIteratorCursor.GetLastElementOffset())

		params = []*commonpb.KeyValuePair{
			{Key: IteratorField, Value: "true"},
			{Key: QueryIterLastPKKey, Value: "pk-7"},
			{Key: QueryIterLastOffsetKey, Value: "2"},
		}
		ret, err = parseQueryParams(params, false, schemapb.DataType_VarChar)
		require.NoError(t, err)
		require.NotNil(t, ret.queryIteratorCursor)
		assert.Equal(t, "pk-7", ret.queryIteratorCursor.GetLastStrPk())

		params = []*commonpb.KeyValuePair{
			{Key: QueryIterLastPKKey, Value: "7"},
			{Key: QueryIterLastOffsetKey, Value: "2"},
		}
		ret, err = parseQueryParams(params, false, schemapb.DataType_Int64)
		assert.Error(t, err)
		assert.Nil(t, ret)

		params = []*commonpb.KeyValuePair{
			{Key: IteratorField, Value: "true"},
			{Key: QueryIterLastPKKey, Value: "7"},
			{Key: QueryIterLastOffsetKey, Value: "-1"},
		}
		ret, err = parseQueryParams(params, false, schemapb.DataType_Int64)
		assert.Error(t, err)
		assert.Nil(t, ret)
	})

	t.Run("test parseQueryIteratorCursor", func(t *testing.T) {
		tests := []struct {
			name          string
			params        []*commonpb.KeyValuePair
			isIterator    bool
			pkDataType    schemapb.DataType
			wantNil       bool
			wantIntPK     int64
			checkIntPK    bool
			wantStrPK     string
			wantOffset    int64
			wantErrSubstr string
		}{
			{
				name:       "no cursor params",
				params:     nil,
				isIterator: true,
				pkDataType: schemapb.DataType_Int64,
				wantNil:    true,
			},
			{
				name:       "int64 pk with zero offset",
				params:     []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}, {Key: QueryIterLastOffsetKey, Value: "0"}},
				isIterator: true,
				pkDataType: schemapb.DataType_Int64,
				wantIntPK:  7,
				checkIntPK: true,
				wantOffset: 0,
			},
			{
				name:       "varchar pk",
				params:     []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "pk-7"}, {Key: QueryIterLastOffsetKey, Value: "2"}},
				isIterator: true,
				pkDataType: schemapb.DataType_VarChar,
				wantStrPK:  "pk-7",
				wantOffset: 2,
			},
			{
				name:          "cursor params require iterator",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}, {Key: QueryIterLastOffsetKey, Value: "2"}},
				isIterator:    false,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "invalid query iterator cursor params",
			},
			{
				name:          "missing offset",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "incomplete query iterator cursor params",
			},
			{
				name:          "missing pk",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastOffsetKey, Value: "2"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "incomplete query iterator cursor params",
			},
			{
				name:          "invalid offset",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}, {Key: QueryIterLastOffsetKey, Value: "abc"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "value for query iterator last element offset is invalid",
			},
			{
				name:          "negative offset",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}, {Key: QueryIterLastOffsetKey, Value: "-1"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "value for query iterator last element offset is invalid",
			},
			{
				name:          "invalid int64 pk",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "abc"}, {Key: QueryIterLastOffsetKey, Value: "2"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "value for query iterator last primary key is invalid",
			},
			{
				name:          "unsupported pk type",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}, {Key: QueryIterLastOffsetKey, Value: "2"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int32,
				wantErrSubstr: "unsupported primary key type",
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				cursor, err := parseQueryIteratorCursor(test.params, test.isIterator, test.pkDataType)
				if test.wantErrSubstr != "" {
					require.Error(t, err)
					assert.Contains(t, err.Error(), test.wantErrSubstr)
					assert.Nil(t, cursor)
					return
				}
				require.NoError(t, err)
				if test.wantNil {
					assert.Nil(t, cursor)
					return
				}
				require.NotNil(t, cursor)
				assert.Equal(t, test.wantOffset, cursor.GetLastElementOffset())
				if test.checkIntPK {
					require.NotNil(t, cursor.LastIntPk)
					assert.Equal(t, test.wantIntPK, cursor.GetLastIntPk())
				}
				if test.wantStrPK != "" {
					require.NotNil(t, cursor.LastStrPk)
					assert.Equal(t, test.wantStrPK, cursor.GetLastStrPk())
				}
			})
		}
	})
}

func Test_filterSystemFields(t *testing.T) {
	outputFieldIDs := []UniqueID{common.RowIDField, common.TimeStampField, common.StartOfUserFieldID}
	filtered := filterSystemFields(outputFieldIDs)
	assert.ElementsMatch(t, []UniqueID{common.StartOfUserFieldID}, filtered)
}
