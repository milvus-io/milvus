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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

func TestGroupedAggregateAliases(t *testing.T) {
	input := []string{"service", "COUNT(pk) AS n", "COUNT(pk) aS num", "COUNT(pk)"}
	aliases, err := parseGroupAggregateAliases(input, []string{"service"}, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"service", "COUNT(pk)", "COUNT(pk)", "COUNT(pk)"}, aliases.expressions(input))
	order := []string{"service", "n:desc:nulls_last", "num"}
	require.Equal(t, []string{"service", "COUNT(pk):desc:nulls_last", "COUNT(pk)"}, aliases.orderBy(order))
	require.Equal(t, "n:desc:nulls_last", order[1])
	require.Equal(t, "COUNT(pk) AS n", input[1])

	key := makeTestInt64Field(101, "service", []int64{1})
	count := makeTestInt64Field(0, "COUNT(pk)", []int64{2})
	// Finalize reuses the same FieldData for identical simple projections.
	result := &milvuspb.QueryResults{FieldsData: []*schemapb.FieldData{key, count, count, count}}
	aliases.renameOutput(result)
	require.Equal(t, []string{"service", "n", "num", "COUNT(pk)"}, result.OutputFields)
	for i, field := range result.FieldsData {
		require.Equal(t, result.OutputFields[i], field.GetFieldName())
	}
	require.Same(t, count.GetScalars().GetLongData(), result.FieldsData[1].GetScalars().GetLongData())
	require.Same(t, count.GetScalars().GetLongData(), result.FieldsData[2].GetScalars().GetLongData())
	require.Equal(t, "COUNT(pk)", count.GetFieldName())
}

func TestGroupedTimestampAggregateAliases(t *testing.T) {
	aliases, err := parseGroupAggregateAliases([]string{"max(ts) AS latest", "max(ts) AS last_seen", "max(ts)"}, []string{"service"}, nil)
	require.NoError(t, err)
	source := &schemapb.FieldData{
		FieldName: "max(ts)", Type: schemapb.DataType_Timestamptz,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{0}}},
		}},
	}
	result := &milvuspb.QueryResults{FieldsData: []*schemapb.FieldData{source, source, source}}
	aliases.renameOutput(result)
	require.NoError(t, extractFieldsFromResults(result.FieldsData, "UTC", []string{"year"}))
	for _, col := range result.GetFieldsData() {
		require.Equal(t, schemapb.DataType_Array, col.GetType())
		values := col.GetScalars().GetArrayData().GetData()
		require.Len(t, values, 1)
		require.Equal(t, []int64{1970}, values[0].GetLongData().GetData())
	}
}

func TestGroupedAggregateAliasValidation(t *testing.T) {
	for _, fields := range [][]string{
		{"count(*) AS service"}, // group key is also an available sort key
		{"count(*) AS other"},   // SDKs resolve field metadata by name
		{"count(*) AS events"},  // struct array parent
		{"avg(x) AS value", "sum(x) AS value"},
		{"count(*) AS"},
		{"count(*) AS x y"},
		{"count(*) AS 1x"},
		{"count(*) AS a:b"},
	} {
		_, err := parseGroupAggregateAliases(fields, []string{"service"}, &schemapb.CollectionSchema{
			Fields:            []*schemapb.FieldSchema{{Name: "service"}, {Name: "other"}},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{{Name: "events"}},
		})
		require.Error(t, err, "%v", fields)
	}

	// Other projections, including AS text inside dynamic property names, still
	// go through standard output-field parsing.
	original := []string{`$meta["value AS label"]`, "service", "count(*)"}
	aliases, err := parseGroupAggregateAliases(original, []string{"service"}, nil)
	require.NoError(t, err)
	require.Nil(t, aliases)
	require.Equal(t, original, aliases.expressions(original))
}
