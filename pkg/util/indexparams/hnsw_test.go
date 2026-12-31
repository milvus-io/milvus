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

package indexparams

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestValidatePartitionKeyIsolationIndexParams(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	key := params.CommonCfg.EnableMaterializedView.Key
	original := params.CommonCfg.EnableMaterializedView.GetValue()
	require.NoError(t, params.Save(key, "true"))
	t.Cleanup(func() { require.NoError(t, params.Save(key, original)) })
	properties := []*commonpb.KeyValuePair{{Key: common.PartitionKeyIsolationKey, Value: "true"}}

	for _, dataType := range []schemapb.DataType{
		schemapb.DataType_FloatVector, schemapb.DataType_Float16Vector,
		schemapb.DataType_BFloat16Vector, schemapb.DataType_BinaryVector,
	} {
		for _, value := range []string{"1", "128", "2147483647"} {
			t.Run(dataType.String()+"/"+value, func(t *testing.T) {
				input := map[string]string{common.IndexTypeKey: "HNSW", PartitionKeyIsolationMinRowsKey: value}
				require.NoError(t, ValidatePartitionKeyIsolationIndexParams(input, dataType, properties))
				require.Equal(t, value, input[PartitionKeyIsolationMinRowsKey])
			})
		}
	}
	for _, value := range []string{"", "0", "-1", "1.5", "true", "invalid", "2147483648", "9223372036854775808"} {
		t.Run("invalid/"+value, func(t *testing.T) {
			err := ValidatePartitionKeyIsolationIndexParams(map[string]string{
				common.IndexTypeKey: "HNSW", PartitionKeyIsolationMinRowsKey: value,
			}, schemapb.DataType_FloatVector, properties)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Equal(t, merr.InputError, merr.GetErrorType(err))
		})
	}
	for _, indexType := range []string{"HNSW_SQ", "HNSW_PQ", "HNSW_PRQ", "IVF_FLAT", "AUTOINDEX", ""} {
		err := ValidatePartitionKeyIsolationIndexParams(map[string]string{
			common.IndexTypeKey: indexType, PartitionKeyIsolationMinRowsKey: "128",
		}, schemapb.DataType_FloatVector, properties)
		require.ErrorIs(t, err, merr.ErrParameterInvalid, indexType)
	}
	input := map[string]string{common.IndexTypeKey: "HNSW", PartitionKeyIsolationMinRowsKey: "128"}
	for _, dataType := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_Int8Vector, schemapb.DataType_SparseFloatVector, schemapb.DataType_ArrayOfVector} {
		require.ErrorIs(t, ValidatePartitionKeyIsolationIndexParams(input, dataType, properties), merr.ErrParameterInvalid)
	}
	for _, properties := range [][]*commonpb.KeyValuePair{nil, {{Key: common.PartitionKeyIsolationKey, Value: "false"}}} {
		require.ErrorIs(t, ValidatePartitionKeyIsolationIndexParams(input, schemapb.DataType_FloatVector, properties), merr.ErrParameterInvalid)
	}
	badProperties := []*commonpb.KeyValuePair{{Key: common.PartitionKeyIsolationKey, Value: "invalid"}}
	err := ValidatePartitionKeyIsolationIndexParams(input, schemapb.DataType_FloatVector, badProperties)
	require.Error(t, err)
	require.Equal(t, merr.SystemError, merr.GetErrorType(err))
	require.Equal(t, merr.SystemError, merr.GetErrorType(merr.Error(merr.Status(err))))

	require.NoError(t, params.Save(key, "false"))
	err = ValidatePartitionKeyIsolationIndexParams(input, schemapb.DataType_FloatVector, properties)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	require.Equal(t, merr.SystemError, merr.GetErrorType(err))
	require.Equal(t, merr.SystemError, merr.GetErrorType(merr.Error(merr.Status(err))))

	// An omitted option must leave existing index definitions unchanged, even when isolation is unavailable.
	legacy := map[string]string{common.IndexTypeKey: "HNSW_SQ"}
	require.NoError(t, ValidatePartitionKeyIsolationIndexParams(legacy, schemapb.DataType_Int8Vector, badProperties))
	require.NotContains(t, legacy, PartitionKeyIsolationMinRowsKey)
}
