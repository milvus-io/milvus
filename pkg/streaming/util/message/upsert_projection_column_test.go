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

package message

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
)

func TestReadInsertOrUpsertColumn(t *testing.T) {
	tsValues := []int64{-1_000_000, 0, 1_700_000_000_000_000}
	validMask := []bool{true, false, true}
	rows := &InsertRows{
		PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}}}},
		RowIdsEncoding: &InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: []int64{11, 12, 13}}},
		Columns: []*schemapb.FieldData{
			{
				FieldId: 101,
				Type:    schemapb.DataType_FloatVector,
				Field: &schemapb.FieldData_Vectors{
					Vectors: &schemapb.VectorField{
						Dim:  2,
						Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4, 5, 6}}},
					},
				},
			},
			{
				FieldId:   102,
				Type:      schemapb.DataType_Timestamptz,
				ValidData: validMask,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_TimestamptzData{
							TimestamptzData: &schemapb.TimestamptzArray{Data: tsValues},
						},
					},
				},
			},
			{
				FieldId: 103,
				Type:    schemapb.DataType_Timestamptz,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_TimestamptzData{
							TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{10, 20, 30}},
						},
					},
				},
				ValidData: nil,
			},
		},
	}
	assignments := []*PartitionSegmentAssignment{
		{PartitionId: 10, Rows: 3, SegmentAssignment: &SegmentAssignment{SegmentId: 100}},
	}

	for _, kind := range []MessageType{MessageTypeInsert, MessageTypeUpsert} {
		t.Run(kind.String(), func(t *testing.T) {
			var mutable MutableMessage
			if kind == MessageTypeInsert {
				mutable = NewInsertMessageBuilderV2().
					WithVChannel("v1").
					WithHeader(&InsertMessageHeaderV2{CollectionId: 1, Partitions: assignments}).
					WithBody(&InsertMessageBody{Rows: rows}).
					MustBuildMutable()
			} else {
				mutable = NewUpsertMessageBuilderV2().
					WithVChannel("v1").
					WithHeader(&UpsertMessageHeader{CollectionId: 1, Partitions: assignments}).
					WithBody(&UpsertMessageBody{Rows: rows}).
					MustBuildMutable()
			}

			// Mutable read of target TIMESTAMPTZ column (field 102)
			col, err := ReadInsertOrUpsertColumn(t.Context(), mutable, 102)
			require.NoError(t, err)
			require.NotNil(t, col)
			assert.Equal(t, int64(102), col.GetFieldId())
			assert.Equal(t, schemapb.DataType_Timestamptz, col.GetType())
			assert.Equal(t, validMask, col.GetValidData())
			assert.Equal(t, tsValues, col.GetScalars().GetTimestamptzData().GetData())

			// Absent column returns (nil, nil)
			absent, err := ReadInsertOrUpsertColumn(t.Context(), mutable, 999)
			require.NoError(t, err)
			assert.Nil(t, absent)

			// Encrypted immutable read
			plaintext := mutable.Payload()
			cipherHeader, err := EncodeProto(&messagespb.CipherHeader{EzId: 1, CollectionId: 1})
			require.NoError(t, err)
			props := mutable.Properties().ToRawMap()
			props[messageCipherHeader] = cipherHeader
			decrypt := mockey.Mock((*mockDecryptor).Decrypt).Return(plaintext, nil).Build()
			defer decrypt.UnPatch()
			cipher := mockey.Mock(getCipher).Return(&mockCipher{}, nil).Build()
			defer cipher.UnPatch()
			decryptor := mockey.Mock((*mockCipher).GetDecryptor).Return(&mockDecryptor{}, nil).Build()
			defer decryptor.UnPatch()

			imm := NewImmutableMesasge(nil, appendHeaderTrailer([]byte("encrypted"), messageParts(mutable).headerBytes), props)
			encCol, err := ReadInsertOrUpsertColumn(t.Context(), imm, 102)
			require.NoError(t, err)
			require.NotNil(t, encCol)
			assert.Equal(t, tsValues, encCol.GetScalars().GetTimestamptzData().GetData())
			assert.Equal(t, validMask, encCol.GetValidData())
			assert.Equal(t, 1, decrypt.Times())
		})
	}

	t.Run("non-insert-or-upsert rejected", func(t *testing.T) {
		col, err := ReadInsertOrUpsertColumn(t.Context(), nil, 102)
		assert.Error(t, err)
		assert.Nil(t, col)
	})
}
