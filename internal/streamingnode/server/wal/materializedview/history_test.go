package materializedview

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func historyRecord(t *testing.T, schema *schemapb.CollectionSchema, keys storage.FieldData, timestamps []int64) storage.Record {
	t.Helper()
	data := &storage.InsertData{Data: map[int64]storage.FieldData{
		common.RowIDField:     &storage.Int64FieldData{Data: []int64{11, 12, 13, 14, 15, 16}},
		common.TimeStampField: &storage.Int64FieldData{Data: timestamps},
		100:                   keys,
		101:                   &storage.Int64FieldData{Data: []int64{9, 7, 2, 9, 9, 6}},
	}}
	reader, err := storage.NewInsertDataRecordReader(data, typeutil.AppendSystemFields(schema))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	rec, err := reader.Next()
	require.NoError(t, err)
	return rec
}

func TestProjectHistoricalRecord(t *testing.T) {
	for _, typ := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		t.Run(typ.String(), func(t *testing.T) {
			info := NewTestDefinition(1, 2, 10, 20)
			info.Schema.Fields[0].DataType = typ
			info.Meta.SourceBinding.SourceFieldIds["score"] = 101
			info.QueryDefinition.Filter = "score >= 5"
			info.Meta.CreateTimetick = 7
			info.Meta.Shards = []*etcdpb.MaterializedViewShard{{PhysicalChannel: "p", Offset: 0, CreateTimetick: 15}, {PhysicalChannel: "q", Offset: 1, CreateTimetick: 50}}
			source := proto.CloneOf(info.Schema)
			source.Fields[0].Name = "renamed"
			source.Fields = append(source.Fields, &schemapb.FieldSchema{FieldID: 101, Name: "renamed_score", DataType: schemapb.DataType_Int64})
			info.Schema.Fields[0].FieldID = 110

			var keys storage.FieldData = &storage.Int64FieldData{Data: []int64{1, 1, 2, 3, 4, 5}}
			var key storage.PrimaryKey = storage.NewInt64PrimaryKey(1)
			if typ == schemapb.DataType_VarChar {
				keys = &storage.StringFieldData{Data: []string{"a", "a", "b", "c", "d", "e"}, DataType: typ}
				key = storage.NewVarCharPrimaryKey("a")
			}
			deletes := storage.NewDeleteData([]storage.PrimaryKey{key, key, key, key}, []uint64{20, 10, 50, 55})
			projector, err := NewHistoryProjector(info, source, "q_1v1", 10, deletes)
			require.NoError(t, err)
			rec := historyRecord(t, source, keys, []int64{10, 20, 30, 50, 51, 49})
			out, err := projector.ProjectRecord(rec, 0, 1000)
			require.NoError(t, err)
			require.Equal(t, "q_2v1", out.ShardName)
			require.EqualValues(t, 20, out.PartitionID)
			require.EqualValues(t, 1000, out.SegmentID)
			require.EqualValues(t, 2, out.CollectionID)
			require.Equal(t, []int64{12, 16}, out.RowIDs)
			require.Equal(t, []uint64{20, 49}, out.Timestamps)
			require.Len(t, out.FieldsData, 1)
			require.EqualValues(t, 110, out.FieldsData[0].FieldId)
			require.Equal(t, "id", out.FieldsData[0].FieldName)
			if typ == schemapb.DataType_VarChar {
				require.Equal(t, []string{"a", "e"}, out.FieldsData[0].GetScalars().GetStringData().Data)
			} else {
				require.Equal(t, []int64{1, 5}, out.FieldsData[0].GetScalars().GetLongData().Data)
			}
			imported, err := projector.ProjectRecord(rec, 25, 1001)
			require.NoError(t, err)
			require.Equal(t, []int64{11, 12, 14, 15, 16}, imported.RowIDs)
			require.Equal(t, []uint64{25, 25, 25, 25, 25}, imported.Timestamps)
			empty, err := projector.ProjectRecord(rec, 50, 1002)
			require.NoError(t, err)
			require.Zero(t, empty.NumRows)
			require.Empty(t, empty.FieldsData)
			require.Empty(t, empty.RowIDs)

			_, err = projector.ProjectRecord(nil, 0, 1)
			require.Error(t, err)
			_, err = projector.ProjectRecord(rec, 0, 0)
			require.Error(t, err)
			_, err = projector.ProjectRecord(historyRecord(t, source, keys, []int64{1, 2, 3, 4, 5, 0}), 0, 1)
			require.Error(t, err)
			missing := proto.CloneOf(source)
			missing.Fields = missing.Fields[:1]
			_, err = projector.ProjectRecord(historyRecord(t, missing, keys, []int64{1, 2, 3, 4, 5, 6}), 0, 1)
			require.Error(t, err)
			_, err = NewHistoryProjector(info, source, "p_1v1", 10)
			require.Error(t, err)
			_, err = NewHistoryProjector(info, source, "q_1v1", 99)
			require.Error(t, err)
			_, err = NewHistoryProjector(info, missing, "q_1v1", 10)
			require.Error(t, err)
			for _, bad := range []*storage.DeleteData{nil, {RowCount: 1}, {Pks: []storage.PrimaryKey{nil}, Tss: []uint64{2}, RowCount: 1}} {
				_, err = NewHistoryProjector(info, source, "q_1v1", 10, bad)
				require.Error(t, err)
			}
			invalid := proto.CloneOf(info)
			inherited := invalid.Meta.Partitioning.GetInheritSource()
			inherited.Pairs = append(inherited.Pairs, inherited.Pairs[0])
			_, err = NewHistoryProjector(invalid, source, "q_1v1", 10)
			require.Error(t, err)
			invalid = proto.CloneOf(info)
			invalid.Meta.Shards[0] = nil
			_, err = NewHistoryProjector(invalid, source, "q_1v1", 10)
			require.Error(t, err)
			info.Meta.Shards = append(info.Meta.Shards, info.Meta.Shards[1])
			_, err = NewHistoryProjector(info, source, "q_1v1", 10)
			require.Error(t, err)
		})
	}
}
