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

package deltacodec

import (
	"testing"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
)

func TestUpdateOnlySchemaAndIdentity(t *testing.T) {
	l := Layout{CollectionID: 1, VChannel: "p_1v0", PKType: schemapb.DataType_Int64, Fields: []Field{{ID: 105, Type: schemapb.DataType_Int64, Nullable: true}}}
	for _, scope := range []int64{-2, -1, 0, 1} {
		l.PartitionID = scope
		err := l.ValidateIdentity()
		if scope == -1 || scope > 0 {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, "partition scope")
		}
	}
	keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}}
	row := Row{TimeTick: 100, Operation: Update, PrimaryKeys: keys, Assignments: []*messagespb.UpdateAssignment{{FieldId: 105, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}}}}
	encoder, err := NewEncoder(l, nil)
	require.NoError(t, err)
	rec, err := encoder.Encode([]Row{row})
	require.NoError(t, err)
	defer rec.Release()
	require.EqualValues(t, 3, rec.NumCols())
	require.Equal(t, "primary_keys", rec.ColumnName(0))
	require.Equal(t, "mutation_ts", rec.ColumnName(1))
	require.Equal(t, []int64{1, 2}, rec.Column(0).(*array.List).ListValues().(*array.Int64).Int64Values())
	require.Equal(t, int64(100), rec.Column(1).(*array.Int64).Value(0))
	require.Equal(t, "0", rec.Schema().Field(0).Metadata.ToMap()["PARQUET:field_id"])
	require.Equal(t, "1", rec.Schema().Field(1).Metadata.ToMap()["PARQUET:field_id"])
	parent := rec.Column(2).(*array.Struct)
	require.False(t, parent.IsNull(0))
	require.True(t, parent.Field(0).IsNull(0))
	row.Operation = Delete
	_, err = encoder.Encode([]Row{row})
	require.Error(t, err)
	row.Operation = Update
	row.Assignments = nil
	_, err = encoder.Encode([]Row{row})
	require.Error(t, err)
}

func TestFlatUpdateKeysRejectEmptyPKs(t *testing.T) {
	for _, pkType := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		t.Run(pkType.String(), func(t *testing.T) {
			l := Layout{CollectionID: 1, VChannel: "p_1v0", PartitionID: 10, PKType: pkType, Fields: []Field{{ID: 105, Type: schemapb.DataType_Int64, Nullable: true}}}
			row := Row{TimeTick: 100, Operation: Update, PrimaryKeys: &schemapb.IDs{}, Assignments: []*messagespb.UpdateAssignment{{FieldId: 105, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}}}}
			encoder, err := NewEncoder(l, nil)
			require.NoError(t, err)
			rec, err := encoder.Encode([]Row{row})
			require.ErrorContains(t, err, "keys")
			require.Nil(t, rec)
		})
	}
}
