package segment

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
)

type materializeTestInsertMessage struct {
	body *msgpb.InsertRequest
}

func (m *materializeTestInsertMessage) MustBody() *msgpb.InsertRequest {
	return m.body
}

func (m *materializeTestInsertMessage) OverwriteBody(body *msgpb.InsertRequest) {
	m.body = body
}

// TestPrepareInsertWithMissingFields tests the missing field filling functionality
func TestPrepareInsertWithMissingFields(t *testing.T) {
	// Create a collection schema with multiple fields including nullable and default value fields
	collSchema := &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64, Name: "RowID"},
			{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64, Name: "Timestamp"},
			{
				FieldID:      100,
				Name:         "pk",
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
				AutoID:       true,
			},
			{
				FieldID:  101,
				Name:     "int32_field",
				DataType: schemapb.DataType_Int32,
				Nullable: false,
				DefaultValue: &schemapb.ValueField{
					Data: &schemapb.ValueField_IntData{
						IntData: 42,
					},
				},
			},
			{
				FieldID:  102,
				Name:     "nullable_float_field",
				DataType: schemapb.DataType_Float,
				Nullable: true,
			},
			{
				FieldID:  103,
				Name:     "default_string_field",
				DataType: schemapb.DataType_String,
				Nullable: false,
				DefaultValue: &schemapb.ValueField{
					Data: &schemapb.ValueField_StringData{
						StringData: "default_string",
					},
				},
			},
		},
	}

	t.Run("test_missing_fields_with_default_values", func(t *testing.T) {
		// Create insert message with only some fields
		insertMsg := &msgstream.InsertMsg{
			BaseMsg: msgstream.BaseMsg{
				BeginTimestamp: 1000,
				EndTimestamp:   1002,
			},
			InsertRequest: &msgpb.InsertRequest{
				SegmentID:    1,
				PartitionID:  1,
				CollectionID: 1,
				FieldsData: []*schemapb.FieldData{
					{
						FieldId:   common.RowIDField,
						FieldName: "RowID",
						Type:      schemapb.DataType_Int64,
						Field: &schemapb.FieldData_Scalars{
							Scalars: &schemapb.ScalarField{
								Data: &schemapb.ScalarField_LongData{
									LongData: &schemapb.LongArray{
										Data: []int64{1, 2, 3},
									},
								},
							},
						},
					},
					{
						FieldId:   common.TimeStampField,
						FieldName: "Timestamp",
						Type:      schemapb.DataType_Int64,
						Field: &schemapb.FieldData_Scalars{
							Scalars: &schemapb.ScalarField{
								Data: &schemapb.ScalarField_LongData{
									LongData: &schemapb.LongArray{
										Data: []int64{1000, 1001, 1002},
									},
								},
							},
						},
					},
					{
						FieldId:   100, // Primary key field
						FieldName: "pk",
						Type:      schemapb.DataType_Int64,
						Field: &schemapb.FieldData_Scalars{
							Scalars: &schemapb.ScalarField{
								Data: &schemapb.ScalarField_LongData{
									LongData: &schemapb.LongArray{
										Data: []int64{1, 2, 3},
									},
								},
							},
						},
					},
					{
						FieldId:   101, // field1 with default value
						FieldName: "int32_field",
						Type:      schemapb.DataType_Int32,
						Field: &schemapb.FieldData_Scalars{
							Scalars: &schemapb.ScalarField{
								Data: &schemapb.ScalarField_IntData{
									IntData: &schemapb.IntArray{
										Data: []int32{1, 2, 3},
									},
								},
							},
						},
					},
				},
				// Missing nullable_float_field (nullable)
				// Missing default_string_field (with default value)
				NumRows:    3,
				Version:    msgpb.InsertDataVersion_ColumnBased,
				Timestamps: []uint64{1, 1, 1},
			},
		}

		insertMsgs := []*msgstream.InsertMsg{insertMsg}
		result, err := PrepareInsert(collSchema, insertMsgs)

		assert.NoError(t, err)
		assert.Len(t, result, 1)
		assert.Equal(t, 3, result[0].data[0].GetRowNum())

		// Check that all fields are present in the result
		insertData := result[0].data[0]
		for i := 0; i < 3; i++ {
			assert.Nil(t, insertData.Data[102].GetRow(i))
			assert.Equal(t, "default_string", insertData.Data[103].GetRow(i))
		}
	})
}

func TestPrepareInsertMaterializesLegacyBM25Output(t *testing.T) {
	collSchema := &schemapb.CollectionSchema{
		Name: "bm25_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{
				FieldID:      100,
				Name:         "pk",
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
			},
			{
				FieldID:  101,
				Name:     "text",
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "max_length", Value: "1024"},
				},
			},
			{
				FieldID:          102,
				Name:             "sparse",
				DataType:         schemapb.DataType_SparseFloatVector,
				IsFunctionOutput: true,
			},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:           "bm25",
				Type:           schemapb.FunctionType_BM25,
				InputFieldIds:  []int64{101},
				OutputFieldIds: []int64{102},
			},
			{
				Name:          "rerank",
				Type:          schemapb.FunctionType_Rerank,
				InputFieldIds: []int64{101},
			},
		},
	}
	insertMsg := &msgstream.InsertMsg{
		BaseMsg: msgstream.BaseMsg{
			BeginTimestamp: 1000,
			EndTimestamp:   1002,
		},
		InsertRequest: &msgpb.InsertRequest{
			SegmentID:    1,
			PartitionID:  1,
			CollectionID: 1,
			NumRows:      3,
			Version:      msgpb.InsertDataVersion_ColumnBased,
			RowIDs:       []int64{10, 11, 12},
			Timestamps:   []uint64{1000, 1001, 1002},
			FieldsData: []*schemapb.FieldData{
				{
					FieldId: 100,
					Type:    schemapb.DataType_Int64,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{1, 2, 3}},
							},
						},
					},
				},
				{
					FieldId: 101,
					Type:    schemapb.DataType_VarChar,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_StringData{
								StringData: &schemapb.StringArray{Data: []string{"hello world", "milvus bm25", "legacy message"}},
							},
						},
					},
				},
			},
		},
	}

	assert.NoError(t, function.GetManager().Alloc(1, "v1", collSchema))
	_, err := function.GetManager().Materialize(context.Background(), 1, "v1", collSchema.GetVersion(), &materializeTestInsertMessage{body: insertMsg.InsertRequest})
	assert.NoError(t, err)
	defer function.GetManager().Release(1, "v1")

	result, err := PrepareInsert(collSchema, []*msgstream.InsertMsg{insertMsg})

	assert.NoError(t, err)
	assert.Len(t, result, 1)
	assert.Contains(t, result[0].bm25Stats, int64(102))
	assert.Equal(t, int64(3), result[0].bm25Stats[102].NumRow())
	assert.NotNil(t, insertMsg.GetFieldsData()[2])
	assert.Equal(t, int64(102), insertMsg.GetFieldsData()[2].GetFieldId())
}

func TestPrepareInsertGroupsMessagesBySegment(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	insert := func(segmentID, pk int64) *msgstream.InsertMsg {
		return &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{
			SegmentID: segmentID, Version: msgpb.InsertDataVersion_ColumnBased, NumRows: 1,
			RowIDs: []int64{pk}, Timestamps: []uint64{1},
			FieldsData: []*schemapb.FieldData{newTestLongFieldData(100, pk)},
		}}
	}
	groups, err := PrepareInsert(schema, []*msgstream.InsertMsg{insert(1, 10), insert(2, 20), insert(1, 11)})
	require.NoError(t, err)
	keys := make(map[int64][]int64)
	for _, group := range groups {
		for _, batch := range group.data {
			keys[group.segmentID] = append(keys[group.segmentID], batch.Data[100].GetRow(0).(int64))
		}
	}
	require.Equal(t, map[int64][]int64{1: {10, 11}, 2: {20}}, keys)
}

func TestPrepareInsertRejectsInvalidBM25Output(t *testing.T) {
	schema := &schemapb.CollectionSchema{Functions: []*schemapb.FunctionSchema{{
		Name: "bm25", Type: schemapb.FunctionType_BM25, OutputFieldIds: []int64{100},
	}}}
	_, err := PrepareInsert(schema, nil)
	require.ErrorContains(t, err, "output field not found")

	stats := make(map[int64]*storage.BM25Stats)
	data := &storage.InsertData{Data: map[int64]storage.FieldData{}}
	require.ErrorContains(t, appendBM25StatsFromInsertData(stats, []int64{100}, data), "not found in insert data")
	data.Data[100] = &storage.Int64FieldData{}
	require.ErrorContains(t, appendBM25StatsFromInsertData(stats, []int64{100}, data), "not sparse vector data")
	require.Empty(t, stats)
}

func TestPrepareInsertRejectsMissingTimestampColumn(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	msg := &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{
		SegmentID: 1, Version: msgpb.InsertDataVersion_ColumnBased, NumRows: 1,
		FieldsData: []*schemapb.FieldData{newTestLongFieldData(100, 1)},
	}}
	_, err := PrepareInsert(schema, []*msgstream.InsertMsg{msg})
	require.ErrorContains(t, err, "no timestamp field in insert data")
}
