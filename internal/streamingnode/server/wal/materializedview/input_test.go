package materializedview

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	mv "github.com/milvus-io/milvus/pkg/v3/proto/materializedviewpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	upsertfixture "github.com/milvus-io/milvus/pkg/v3/streaming/util/message/testutils"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestMaterializedViewCommittedInput(t *testing.T) {
	fields := []*schemapb.FieldSchema{{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64}, {FieldID: 101, Name: "score", Nullable: true, DataType: schemapb.DataType_Int64}}
	source := &schemapb.CollectionSchema{Name: "events", Fields: fields}
	target := &schemapb.CollectionSchema{Name: "high", Fields: []*schemapb.FieldSchema{proto.CloneOf(fields[0])}}
	target.Fields[0].FieldID = 110
	info := &etcdpb.MaterializedViewInfo{Schema: target, QueryDefinition: &mv.QueryDefinition{OutputFields: []string{"id"}}, Meta: &etcdpb.MaterializedViewMeta{MaterializedViewId: 42, SourceBinding: &mv.SourceBinding{SourceCollectionId: 11, SourceFieldIds: map[string]int64{"id": 100, "score": 101}}, Partitioning: &mv.MaterializedViewPartitioning{Strategy: &mv.MaterializedViewPartitioning_InheritSource{InheritSource: &mv.InheritedPartitions{Pairs: []*mv.InheritedPartitionPair{{SourcePartitionId: 12, TargetPartitionId: 43}}}}}}}
	col := func(id int64, name string, values []int64) *schemapb.FieldData {
		return &schemapb.FieldData{FieldId: id, FieldName: name, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}}}}
	}
	score := col(101, "score", []int64{8, 3, 0})
	score.ValidData = []bool{true, true, false}
	data := &message.InsertRequest{Version: msgpb.InsertDataVersion_ColumnBased, NumRows: 3, RowIDs: []int64{91, 92, 93}, Timestamps: []uint64{1, 1, 1}, FieldsData: []*schemapb.FieldData{col(100, "id", []int64{20, 21, 22}), score}}
	header := &message.InsertMessageHeader{CollectionId: 11, Partitions: []*message.PartitionSegmentAssignment{{PartitionId: 12, Rows: 3, BinarySize: 200, SegmentAssignment: &message.SegmentAssignment{SegmentId: 13}, MaterializedViewAssignments: []*messagespb.MaterializedViewInsertAssignment{{MaterializedViewId: 42, PartitionId: 43, SegmentAssignment: &message.SegmentAssignment{SegmentId: 44}}}}}}
	immutable := func(m message.MutableMessage) message.ImmutableMessage {
		return m.WithTimeTick(90).WithLastConfirmed(walimplstest.NewTestMessageID(8)).IntoImmutableMessage(walimplstest.NewTestMessageID(9))
	}
	insert := immutable(message.NewInsertMessageBuilderV1().WithVChannel("p_11v0").WithHeader(header).WithBody(data).MustBuildMutable())
	for _, tc := range []struct {
		filter string
		ids    []int64
	}{{"", []int64{20, 21, 22}}, {"score >= 5", []int64{20}}, {"score in [3,8]", []int64{20, 21}}, {"not (score in [8])", []int64{21}}, {"score is null", []int64{22}}, {"score > 50", nil}, {"score > 7 or score is null", []int64{20, 22}}} {
		t.Run(tc.filter, func(t *testing.T) {
			info.QueryDefinition.Filter = tc.filter
			s, err := Bind(info, source)
			require.NoError(t, err)
			bytes, err := proto.Marshal(s)
			require.NoError(t, err)
			recovered := &mv.ShardState{}
			require.NoError(t, proto.Unmarshal(bytes, recovered))
			in, err := NewInput("p_42v0", 42, recovered, target)
			require.NoError(t, err)
			result, keys, err := in.Derive(t.Context(), insert)
			require.NoError(t, err)
			require.Equal(t, tc.ids, keys.GetIntId().GetData())
			derived := message.MustAsImmutableInsertMessageV1(result)
			body, err := derived.Body(t.Context())
			require.NoError(t, err)
			require.Same(t, body, derived.MustBody())
			require.EqualValues(t, header.Partitions[0].BinarySize, derived.EstimateSize())
			for _, wire := range [][]byte{derived.Payload(), derived.IntoMessageProto().Payload, derived.IntoImmutableMessageProto().Payload} {
				decoded := &message.InsertRequest{}
				require.NoError(t, proto.Unmarshal(wire, decoded))
				require.True(t, proto.Equal(body, decoded))
			}
			require.True(t, proto.Equal(data, message.MustAsImmutableInsertMessageV1(insert).MustBody()))
			require.Equal(t, uint64(len(tc.ids)), body.NumRows)
			require.Equal(t, int64(44), body.SegmentID)
			require.Equal(t, int64(43), body.PartitionID)
			require.Equal(t, insert.MessageID(), result.MessageID())
			require.Equal(t, insert.TimeTick(), result.TimeTick())
			if len(tc.ids) > 0 {
				require.Len(t, body.FieldsData, 1)
				require.Equal(t, int64(110), body.FieldsData[0].FieldId)
				require.Equal(t, tc.ids, body.FieldsData[0].GetScalars().GetLongData().Data)
			}
			// V2 carries the PK separately from the ordinary columns. A
			// rejected replacement must still delete the old version.
			oldKeys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{20, 21, 99}}}}
			unified := upsertfixture.Body(data, &message.DeleteRequest{PrimaryKeys: oldKeys, PartitionID: 12})
			v2 := immutable(message.NewInsertMessageBuilderV2().WithVChannel("p_11v0").
				WithHeader(&message.InsertMessageHeaderV2{CollectionId: 11, Partitions: header.Partitions}).
				WithBody(&message.InsertMessageBody{Rows: unified.Rows}).MustBuildMutable())
			projected, v2Keys, err := in.Derive(t.Context(), v2)
			require.NoError(t, err)
			require.True(t, proto.Equal(keys, v2Keys))
			require.Equal(t, body.RowIDs, message.MustAsImmutableInsertMessageV1(projected).MustBody().RowIDs)
			// V2 row placements are independent of the order of the partition headers.
			split := proto.CloneOf(unified.Rows)
			split.PartitionIndexes = []uint32{1, 0, 1}
			first, second := proto.CloneOf(header.Partitions[0]), proto.CloneOf(header.Partitions[0])
			first.Rows, second.Rows, second.PartitionId = 1, 2, 14
			second.MaterializedViewAssignments[0].PartitionId = 45
			multi := immutable(message.NewInsertMessageBuilderV2().WithVChannel("p_11v0").
				WithHeader(&message.InsertMessageHeaderV2{CollectionId: 11, Partitions: []*message.PartitionSegmentAssignment{first, second}}).
				WithBody(&message.InsertMessageBody{Rows: split}).MustBuildMutable())
			routed, routedKeys, err := in.Derive(t.Context(), multi)
			require.NoError(t, err)
			require.ElementsMatch(t, tc.ids, routedKeys.GetIntId().GetData())
			require.NoError(t, message.AsImmutableTxnMessage(routed).RangeOver(func(child message.ImmutableMessage) error {
				batch := message.MustAsImmutableInsertMessageV1(child).MustBody()
				for _, row := range batch.RowIDs {
					require.Equal(t, row == 92, batch.PartitionID == 43)
				}
				return nil
			}))
			upsert := immutable(message.NewUpsertMessageBuilderV2().WithVChannel("p_11v0").
				WithHeader(&message.UpsertMessageHeader{CollectionId: 11, Partitions: header.Partitions, DeleteRows: 3}).
				WithBody(unified).MustBuildMutable())
			effects, upsertKeys, err := in.Derive(t.Context(), upsert)
			require.NoError(t, err)
			require.True(t, proto.Equal(keys, upsertKeys))
			require.Equal(t, message.MessageTypeTxn, effects.MessageType())
			require.Equal(t, upsert.TimeTick(), effects.TimeTick())
			require.Equal(t, upsert.MessageID(), effects.MessageID())
			require.Equal(t, upsert.LastConfirmedMessageID(), effects.LastConfirmedMessageID())
			projectedTxn := message.AsImmutableTxnMessage(effects)
			require.Equal(t, 2, projectedTxn.Size())
			require.Equal(t, in.Channel, projectedTxn.Begin().VChannel())
			require.Equal(t, in.Channel, projectedTxn.Commit().VChannel())
			require.Positive(t, projectedTxn.EstimateSize())
			require.Equal(t, messageutil.TransformLogKindDelete, messageutil.ClassifyTransformLogMessage(effects))
			require.NoError(t, projectedTxn.RangeOver(func(child message.ImmutableMessage) error {
				require.Equal(t, in.Channel, child.VChannel())
				require.Equal(t, upsert.TimeTick(), child.TimeTick())
				if child.MessageType() == message.MessageTypeInsert {
					projectedBody := message.MustAsImmutableInsertMessageV1(child).MustBody()
					require.True(t, proto.Equal(body, projectedBody))
				} else {
					deleted := message.MustAsImmutableDeleteMessageV1(child).MustBody()
					require.EqualValues(t, 43, deleted.PartitionID)
					require.True(t, proto.Equal(oldKeys, deleted.PrimaryKeys))
					require.Equal(t, []uint64{90, 90, 90}, deleted.Timestamps)
				}
				return nil
			}))
			in.DurableDeleteThrough = 90
			replayed, _, err := in.Derive(t.Context(), upsert)
			require.NoError(t, err)
			require.Equal(t, message.MessageTypeInsert, replayed.MessageType())
			in.DurableDeleteThrough = 0

			deletion := immutable(message.NewDeleteMessageBuilderV1().WithVChannel("p_11v0").WithHeader(&message.DeleteMessageHeader{CollectionId: 11, Rows: 1}).WithBody(&message.DeleteRequest{CollectionID: 11, PartitionID: 12, PrimaryKeys: keys}).MustBuildMutable())
			out, _, err := in.Derive(t.Context(), deletion)
			require.NoError(t, err)
			del := message.MustAsImmutableDeleteMessageV1(out).MustBody()
			require.Equal(t, int64(43), del.PartitionID)
			require.True(t, proto.Equal(keys, del.PrimaryKeys))

			session := message.TxnContext{TxnID: 71, Keepalive: time.Second}
			begin := immutable(message.NewBeginTxnMessageBuilderV2().WithVChannel("p_11v0").WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable().WithTxnContext(session))
			commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("p_11v0").WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable().WithTxnContext(session).WithTimeTick(100).WithLastConfirmed(walimplstest.NewTestMessageID(9)).IntoImmutableMessage(walimplstest.NewTestMessageID(10))
			txn, err := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin)).Add(deletion).Add(upsert).Build(message.MustAsImmutableCommitTxnMessageV2(commit))
			require.NoError(t, err)
			result, keys, err = in.Derive(t.Context(), txn)
			require.NoError(t, err)
			require.Equal(t, tc.ids, keys.GetIntId().GetData())
			targetTxn := message.AsImmutableTxnMessage(result)
			require.Equal(t, txn.MessageID(), targetTxn.MessageID())
			require.Equal(t, in.Channel, targetTxn.VChannel())
			require.Equal(t, 3, targetTxn.Size())
			var operations []message.MessageType
			require.NoError(t, targetTxn.RangeOver(func(m message.ImmutableMessage) error {
				operations = append(operations, m.MessageType())
				if m.MessageType() == message.MessageTypeDelete {
					for _, ts := range message.MustAsImmutableDeleteMessageV1(m).MustBody().Timestamps {
						require.EqualValues(t, 100, ts)
					}
				}
				require.Equal(t, uint64(100), m.TimeTick())
				require.Equal(t, in.Channel, m.VChannel())
				return nil
			}))
			require.Equal(t, []message.MessageType{message.MessageTypeDelete, message.MessageTypeInsert, message.MessageTypeDelete}, operations)
		})
	}
}

func TestMaterializedInputRoutingAfterRecovery(t *testing.T) {
	info := NewTestDefinition(1, 2, 10, 20)
	info.Schema.Fields[0].DataType = schemapb.DataType_VarChar
	info.QueryDefinition.Filter = "id != 'skip'"
	state, err := Bind(info, info.Schema)
	require.NoError(t, err)
	in, err := NewInput("p_2v0", 2, state, info.Schema)
	require.NoError(t, err)
	in.DurableDeleteThrough = 15
	immutable := func(raw message.MutableMessage, tick uint64) message.ImmutableMessage {
		id := walimplstest.NewTestMessageID(int64(tick))
		return raw.WithTimeTick(tick).WithLastConfirmed(id).IntoImmutableMessage(id)
	}
	del := func(part int64, plan []byte, tick uint64) (message.ImmutableMessage, error) {
		d := message.NewDeleteMessageBuilderV1().WithVChannel("p_1v0").WithHeader(&message.DeleteMessageHeader{CollectionId: 1}).WithBody(&message.DeleteRequest{PartitionID: part, SerializedExprPlan: plan}).MustBuildMutable()
		out, _, err := in.Derive(t.Context(), immutable(d, tick))
		return out, err
	}
	out, err := del(99, nil, 15)
	require.NoError(t, err)
	require.Nil(t, out)
	_, err = del(99, nil, 16)
	require.ErrorContains(t, err, "unbound source delete partition")
	_, err = del(10, []byte{1}, 16)
	require.ErrorContains(t, err, "keys have not been resolved")
	out, err = del(common.AllPartitionsID, nil, 16)
	require.NoError(t, err)
	require.EqualValues(t, common.AllPartitionsID, message.MustAsImmutableDeleteMessageV1(out).MustBody().PartitionID)

	pk := &schemapb.FieldData{FieldId: 100, Type: schemapb.DataType_VarChar, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"keep", "skip"}}}}}}
	batch := &message.InsertRequest{NumRows: 2, RowIDs: []int64{50, 51}, FieldsData: []*schemapb.FieldData{pk}}
	h := &message.InsertMessageHeader{CollectionId: 1}
	derive := func() (message.ImmutableMessage, *schemapb.IDs, error) {
		raw := message.NewInsertMessageBuilderV1().WithVChannel("p_1v0").WithHeader(h).WithBody(batch).MustBuildMutable()
		return in.Derive(t.Context(), immutable(raw, 16))
	}
	_, _, err = derive()
	require.ErrorContains(t, err, "one source partition")
	h.Partitions = []*message.PartitionSegmentAssignment{{PartitionId: 10}}
	_, _, err = derive()
	require.ErrorContains(t, err, "missing insert assignment")
	h.Partitions[0].MaterializedViewAssignments = []*messagespb.MaterializedViewInsertAssignment{{MaterializedViewId: 2, PartitionId: 20, SegmentAssignment: &message.SegmentAssignment{SegmentId: 21}}}
	out, keys, err := derive()
	require.NoError(t, err)
	require.Equal(t, []string{"keep"}, keys.GetStrId().Data)
	require.Equal(t, []int64{50}, message.MustAsImmutableInsertMessageV1(out).MustBody().RowIDs)
	batch.FieldsData = nil
	_, _, err = derive()
	require.ErrorContains(t, err, "missing materialized view input")
}
