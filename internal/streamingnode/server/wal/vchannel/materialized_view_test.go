package vchannel

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/materializedview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestInheritedMaterializedPartitionRecovery(t *testing.T) {
	const src = "p_1v0"
	const target = "p_2v0"
	info := materializedview.NewTestDefinition(1, 2, 10, 20)
	config := PChannelManagerConfig{PChannel: "p", Runtime: moduleapi.Runtime{Scheduler: &recordingVChannelScheduler{}}, SummaryManager: walsummary.NewManager(walsummary.ManagerConfig{})}
	config.VChannelMetas = map[string]*streamingpb.VChannelMeta{src: {
		Vchannel: src, State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, CreateCollectionTimeTick: 1, CheckpointTimeTick: 1,
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
			CollectionId: 1,
			Partitions:   []*streamingpb.PartitionInfoOfVChannel{{PartitionId: 10, State: streamingpb.PartitionState_PARTITION_STATE_NORMAL}},
			Schemas:      []*streamingpb.CollectionSchemaOfVChannel{{Schema: proto.CloneOf(info.Schema), CheckpointTimeTick: 1, State: streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL}},
		},
	}}
	m, err := NewPChannelRecoveryManager(config)
	require.NoError(t, err)
	defer m.Close()
	observe := func(m *PChannelRecoveryManager, raw message.MutableMessage, tt uint64) {
		r := raw.WithTimeTick(tt).WithLastConfirmed(walimplstest.NewTestMessageID(int64(tt) - 1)).IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
		owner := message.NewOwnedImmutableMessage(r, nil)
		h := owner.Clone()
		m.ObserveMessage(t.Context(), h)
		require.False(t, h.IsPoisoned())
		h.Release()
		owner.Release()
	}
	create := func(id int64) message.MutableMessage {
		def := proto.CloneOf(info)
		def.Meta.MaterializedViewId = id
		return message.NewCreateMaterializedViewMessageBuilderV1().WithVChannel(src).WithHeader(&message.CreateMaterializedViewMessageHeader{MaterializedViewId: id}).WithBody(&message.CreateMaterializedViewMessageBody{MaterializedViewInfo: def}).MustBuildMutable()
	}
	observe(m, create(2), 5)
	observe(m, create(2), 5)
	observe(m, create(3), 6)
	require.Len(t, m.materializedInputs(src), 2)
	partition := func() message.MutableMessage {
		return message.NewCreatePartitionMessageBuilderV1().WithVChannel(src).WithHeader(&message.CreatePartitionMessageHeader{CollectionId: 1, PartitionId: 11, MaterializedViewPartitions: []*messagespb.MaterializedViewPartitionCreation{{MaterializedViewId: 2, TargetPartitionId: 21}, {MaterializedViewId: 3, TargetPartitionId: 31}}}).WithBody(&message.CreatePartitionRequest{}).MustBuildMutable()
	}
	observe(m, partition(), 7)
	for _, b := range m.materializedInputs(src) {
		require.Contains(t, b.input.Partitions, int64(11))
	}
	config.VChannelMetas = map[string]*streamingpb.VChannelMeta{src: m.Module(src).vchannelView.AssignmentMeta(), target: m.Module(target).vchannelView.AssignmentMeta()}
	restored, err := NewPChannelRecoveryManager(config)
	require.NoError(t, err)
	defer restored.Close()
	require.Len(t, restored.materializedInputs(src), 1)
	observe(restored, partition(), 7)
	in := restored.materializedInputs(src)[0].input
	require.EqualValues(t, 21, in.Partitions[11])
	// Summary takes the actual keys, even while this target has no local growing segment.
	header := &message.InsertMessageHeader{CollectionId: 1, Partitions: []*message.PartitionSegmentAssignment{{PartitionId: 11, Rows: 2, BinarySize: 80, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 101}, MaterializedViewAssignments: []*messagespb.MaterializedViewInsertAssignment{{MaterializedViewId: 2, PartitionId: 21, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 201}}}}}}
	col := &schemapb.FieldData{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{4, 9}}}}}}
	insert := message.NewInsertMessageBuilderV1().WithVChannel(src).WithHeader(header).WithBody(&message.InsertRequest{NumRows: 2, RowIDs: []int64{4, 9}, FieldsData: []*schemapb.FieldData{col}}).MustBuildMutable().WithTimeTick(8).WithLastConfirmed(walimplstest.NewTestMessageID(7)).IntoImmutableMessage(walimplstest.NewTestMessageID(8))
	owner := message.NewOwnedImmutableMessage(insert, nil)
	h := owner.Clone()
	keys, deliver, err := restored.PrepareMaterializedInputs(t.Context(), h)
	require.NoError(t, err)
	require.Equal(t, []int64{9}, keys[target].GetIntId().GetData())
	deliver()
	h.Release()
	owner.Release()
	observe(restored, message.NewDropPartitionMessageBuilderV1().WithVChannel(src).WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1, PartitionId: 11}).WithBody(&message.DropPartitionRequest{}).MustBuildMutable(), 9)
	require.NotContains(t, in.Partitions, int64(11))
	observe(m, message.NewDropMaterializedViewMessageBuilderV1().WithVChannel(src).WithHeader(&message.DropMaterializedViewMessageHeader{MaterializedViewId: 3}).WithBody(&message.DropMaterializedViewMessageBody{}).MustBuildMutable(), 10)
	require.Len(t, m.materializedInputs(src), 1)
	observe(m, message.NewDropCollectionMessageBuilderV1().WithVChannel(src).WithHeader(&message.DropCollectionMessageHeader{CollectionId: 1}).WithBody(&message.DropCollectionRequest{}).MustBuildMutable(), 11)
	require.Empty(t, m.materializedInputs(src))
}
