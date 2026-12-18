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

package schemautil

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMaterializeFieldCachePolicy(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{
			{Key: common.EvictableScalarFieldKey, Value: "true"},
			{Key: common.EvictableVectorFieldKey, Value: "false"},
			{Key: common.WarmupScalarFieldKey, Value: "sync"},
		},
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "scalar", DataType: schemapb.DataType_Int64},
			{FieldID: 2, Name: "vector", DataType: schemapb.DataType_FloatVector},
			{
				FieldID:  3,
				Name:     "explicit_scalar",
				DataType: schemapb.DataType_Int64,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.EvictableKey, Value: "false"},
					{Key: common.WarmupKey, Value: "async"},
				},
			},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID: 10,
				Name:    "explicit_struct",
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.EvictableKey, Value: "false"},
					{Key: common.WarmupKey, Value: "disable"},
				},
				Fields: []*schemapb.FieldSchema{
					{FieldID: 11, Name: "nested_scalar", DataType: schemapb.DataType_Int64},
				},
			},
			{
				FieldID: 20,
				Name:    "collection_struct",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 21, Name: "nested_vector", DataType: schemapb.DataType_FloatVector},
				},
			},
		},
	}

	materialized := MaterializeFieldCachePolicy(schema)
	require.NotSame(t, schema, materialized)
	for _, fieldID := range []int64{1, 2, 11, 21} {
		field := typeutil.GetFieldByID(schema, fieldID)
		require.NotNil(t, field)
		_, exists := common.IsEvictableEnabled(field.GetTypeParams()...)
		require.False(t, exists, "field %d", fieldID)
	}

	assertEvictable := func(fieldID int64, expected bool) {
		helper, err := typeutil.CreateSchemaHelper(materialized)
		require.NoError(t, err)
		field, err := helper.GetFieldFromID(fieldID)
		require.NoError(t, err)
		actual, exists := common.IsEvictableEnabled(field.GetTypeParams()...)
		require.True(t, exists)
		assert.Equal(t, expected, actual)
	}
	assertEvictable(1, true)
	assertEvictable(2, false)
	assertEvictable(3, false)
	assertEvictable(11, false)
	assertEvictable(21, false)

	for id, expected := range map[int64]string{1: "sync", 3: "async", 11: "disable"} {
		field := typeutil.GetFieldByID(materialized, id)
		policy, exists := common.GetWarmupPolicy(field.GetTypeParams()...)
		require.True(t, exists, "field %d", id)
		assert.Equal(t, expected, policy, "field %d", id)
	}
	assert.Same(t, materialized, MaterializeFieldCachePolicy(materialized))

	noOverrides := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 1, DataType: schemapb.DataType_Int64}},
	}
	assert.Same(t, noOverrides, MaterializeFieldCachePolicy(noOverrides))
}
