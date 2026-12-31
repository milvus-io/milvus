package pipeline

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/writebuffer"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/util/streamingutil"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestWriteNodeMaterializesPrimaryKeyBeforeEmbedding(t *testing.T) {
	t.Setenv(streamingutil.MilvusStreamingServiceEnabled, "1")
	pk := &schemapb.FieldSchema{FieldID: 100, Name: "text", IsPrimaryKey: true, DataType: schemapb.DataType_VarChar}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 0, Name: "RowID", DataType: schemapb.DataType_Int64},
			{FieldID: 1, Name: "Timestamp", DataType: schemapb.DataType_Int64},
			pk,
			{FieldID: 101, Name: "embedding", IsFunctionOutput: true, DataType: schemapb.DataType_SparseFloatVector},
		},
		Functions: []*schemapb.FunctionSchema{{
			Name: "bm25", Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101},
		}},
	}
	node := &writeNode{
		collectionID: 1, channelName: "p_1v0", pkField: pk,
		metacache:     metacache.NewMetaCache(&datapb.ChannelWatchInfo{Vchan: &datapb.VchannelInfo{}, Schema: schema}, nil, nil),
		functionStore: function.NewFunctionRunnerLocalStore(), wbManager: writebuffer.NewManager(nil),
	}
	defer node.Free()
	var fillErr error
	fill := mockey.Mock((*function.FunctionRunnerLocalStore).FillEmbeddingData).To(func(_ int64, _ *schemapb.CollectionSchema, body *msgpb.InsertRequest) error {
		require.Len(t, body.FieldsData, 1)
		require.EqualValues(t, 100, body.FieldsData[0].GetFieldId())
		require.Equal(t, []string{"search me"}, body.FieldsData[0].GetScalars().GetStringData().GetData())
		if fillErr != nil {
			return fillErr
		}
		body.FieldsData = append(body.FieldsData, &schemapb.FieldData{
			FieldId: 101, Type: schemapb.DataType_SparseFloatVector,
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim: 2, Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{
					Dim: 2, Contents: [][]byte{typeutil.CreateSparseFloatRow([]uint32{1}, []float32{1})},
				}},
			}},
		})
		return nil
	}).Build()
	defer fill.UnPatch()
	buffer := mockey.Mock(mockey.GetMethod(node.wbManager, "BufferData")).Return(nil).Build()
	defer buffer.UnPatch()

	rows := &messagespb.InsertRows{
		PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"search me"}}}},
		RowIdsEncoding: &messagespb.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: []int64{7}}},
	}
	msg := message.NewInsertMessageBuilderV2().WithVChannel(node.channelName).
		WithHeader(&messagespb.InsertMessageHeaderV2{CollectionId: 1, Partitions: []*messagespb.PartitionSegmentAssignment{
			{PartitionId: 10, Rows: 1, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 100}},
		}}).WithBody(&messagespb.InsertMessageBody{Rows: rows}).MustBuildMutable().
		WithTimeTick(20).WithLastConfirmed(rmq.NewRmqID(1)).IntoImmutableMessage(rmq.NewRmqID(2))
	pack, err := adaptor.NewMsgPackFromMessage(msg)
	require.NoError(t, err)
	insert := pack.Msgs[0].(*msgstream.InsertMsg)
	require.NotNil(t, insert.StandalonePrimaryKeys)
	require.Empty(t, insert.GetFieldsData())
	fg := &FlowGraphMsg{
		InsertMessages: []*msgstream.InsertMsg{insert},
	}
	// Incomplete position ranges must leave the standalone key untouched.
	require.Empty(t, node.Operate([]Msg{fg}))
	fg.StartPositions = []*msgpb.MsgPosition{{Timestamp: 10}}
	require.Empty(t, node.Operate([]Msg{fg}))
	require.NotNil(t, insert.StandalonePrimaryKeys)
	fg.EndPositions = []*msgpb.MsgPosition{{Timestamp: 20}}
	require.Len(t, node.Operate([]Msg{fg}), 1)
	require.Nil(t, insert.StandalonePrimaryKeys)
	require.Len(t, insert.GetFieldsData(), 2)
	require.Len(t, fg.InsertData, 1)
	require.EqualValues(t, 100, fg.InsertData[0].GetSegmentID())
	require.Equal(t, 1, fill.Times())
	require.Equal(t, 1, buffer.Times())

	// A failed embedding must not reach the buffer. Retrying with the
	// materialized key must not append another primary-key column.
	insert.FieldsData = insert.FieldsData[:1]
	fillErr = context.Canceled
	require.PanicsWithValue(t, fillErr, func() { node.Operate([]Msg{fg}) })
	require.Equal(t, 1, buffer.Times())
	fillErr = nil
	require.Len(t, node.Operate([]Msg{fg}), 1)
	require.Len(t, insert.GetFieldsData(), 2)
	require.Equal(t, 2, buffer.Times())

	// A schema mismatch must fail before embedding or buffering any rows.
	insert.StandalonePrimaryKeys = &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}}
	insert.FieldsData = nil
	require.Panics(t, func() { node.Operate([]Msg{fg}) })
	require.Equal(t, 3, fill.Times())
	require.Equal(t, 2, buffer.Times())
}
