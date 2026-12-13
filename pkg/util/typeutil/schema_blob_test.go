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

package typeutil

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestIsBlobType(t *testing.T) {
	assert.True(t, IsBlobType(schemapb.DataType_Blob))
	assert.False(t, IsBlobType(schemapb.DataType_VarChar))
	assert.False(t, IsBlobType(schemapb.DataType_JSON))
	assert.False(t, IsStringType(schemapb.DataType_Blob))
	assert.False(t, IsPrimitiveType(schemapb.DataType_Blob))
	assert.False(t, IsClusteringKeyType(schemapb.DataType_Blob))
	assert.False(t, IsPrimaryFieldType(schemapb.DataType_Blob))
	assert.False(t, isExternalFieldTypeSupported(schemapb.DataType_Blob))
}

func TestHasBlobField(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
	assert.False(t, HasBlobField(nil))
	assert.False(t, HasBlobField(schema))

	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 101, Name: "blob", DataType: schemapb.DataType_Blob})
	assert.True(t, HasBlobField(schema))
}

func TestBlobFieldSize(t *testing.T) {
	assert.True(t, IsVariableDataType(schemapb.DataType_Blob))

	blob := &schemapb.FieldSchema{
		FieldID:    101,
		Name:       "blob",
		DataType:   schemapb.DataType_Blob,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "100"}},
	}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{blob}}

	// BLOB follows the VarChar max_length policy instead of counting as 0 bytes.
	size, err := EstimateMaxSizePerRecord(schema)
	require.NoError(t, err)
	assert.Equal(t, 100, size)
	size, err = EstimateAvgSizePerRecord(schema)
	require.NoError(t, err)
	assert.Equal(t, 50, size)
	size, err = EstimateSizePerRecord(schema)
	require.NoError(t, err)
	assert.Equal(t, 100, size)

	blob.TypeParams = nil
	_, err = EstimateSizePerRecord(schema)
	assert.ErrorIs(t, err, merr.ErrParameterMissing)
}

func TestGenEmptyBlobFieldData(t *testing.T) {
	field, err := GenEmptyFieldData(&schemapb.FieldSchema{FieldID: 101, Name: "blob", DataType: schemapb.DataType_Blob})
	require.NoError(t, err)
	assert.Equal(t, schemapb.DataType_Blob, field.GetType())
	assert.Equal(t, int64(101), field.GetFieldId())
	require.NotNil(t, field.GetScalars().GetBytesData())
	assert.Empty(t, field.GetScalars().GetBytesData().GetData())
}

// A client may omit the bytes_data payload when every row is NULL.
func TestNormalizeAllNullBlobFieldData(t *testing.T) {
	field := &schemapb.FieldData{
		Type:      schemapb.DataType_Blob,
		FieldName: "blob", FieldId: 101,
		ValidData: []bool{false, false},
	}
	wire, err := proto.Marshal(field)
	require.NoError(t, err)
	field = &schemapb.FieldData{}
	require.NoError(t, proto.Unmarshal(wire, field))
	require.Nil(t, field.Field)

	require.True(t, ValidateAndNormalizeFieldDataValidData(field))
	assert.Equal(t, []bool{false, false}, GetFieldDataValidData(field))
	assert.Equal(t, []bool{false, false}, field.GetScalars().GetValidData())
	require.NotNil(t, field.GetScalars().GetBytesData())
	assert.Empty(t, field.GetScalars().GetBytesData().GetData())
}
