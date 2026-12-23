package vchannel

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	sncatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/materializedview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	upsertfixture "github.com/milvus-io/milvus/pkg/v3/streaming/util/message/testutils"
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
		require.NoError(t, m.ObserveMessage(t.Context(), h))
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
	require.Equal(t, src, m.QueryMVCCChannel(src))
	require.Equal(t, src, m.QueryMVCCChannel(target))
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
	require.Equal(t, src, restored.QueryMVCCChannel(target))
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
	require.NoError(t, deliver())
	h.Release()
	owner.Release()
	// After recovery, target delivery must retain the physical source until
	// both L1 and L0 release it. An admission error poisons the same handle.
	body := upsertfixture.Body(message.MustAsImmutableInsertMessageV1(insert).MustBody(), &message.DeleteRequest{
		PartitionID: 11, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{4, 9}}}},
	})
	upsert := message.NewUpsertMessageBuilderV2().WithVChannel(src).
		WithHeader(&message.UpsertMessageHeader{CollectionId: 1, Partitions: header.Partitions, DeleteRows: 2}).
		WithBody(body).MustBuildMutable().WithTimeTick(9).WithLastConfirmed(walimplstest.NewTestMessageID(8)).IntoImmutableMessage(walimplstest.NewTestMessageID(9))
	owner = message.NewOwnedImmutableMessage(upsert, nil)
	h = owner.Clone()
	keys, deliver, err = restored.PrepareMaterializedInputs(t.Context(), h)
	require.NoError(t, err)
	require.Equal(t, []int64{9}, keys[target].GetIntId().GetData())
	func() {
		fail := mockey.Mock((*VChannelRecoveryModule).observeMessage).Return(true, context.Canceled).Build()
		defer fail.UnPatch()
		require.ErrorIs(t, deliver(), context.Canceled)
	}()
	require.True(t, h.IsPoisoned())
	require.Empty(t, restored.pendingMaterializedTargets(src, 9))
	h.Release()
	owner.Release()

	owner = message.NewOwnedImmutableMessage(upsert, nil)
	h = owner.Clone()
	_, deliver, err = restored.PrepareMaterializedInputs(t.Context(), h)
	require.NoError(t, err)
	require.NoError(t, deliver())
	h.Release()
	owner.Release()
	require.True(t, restored.pendingMaterializedTargets(src, 9)[restored.Module(target)])
	observe(restored, message.NewDropPartitionMessageBuilderV1().WithVChannel(src).WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1, PartitionId: 11}).WithBody(&message.DropPartitionRequest{}).MustBuildMutable(), 10)
	require.NotContains(t, in.Partitions, int64(11))
	require.EqualValues(t, 21, restored.materializedInputs(src)[0].deletePartitions[11])
	observe(m, message.NewDropMaterializedViewMessageBuilderV1().WithVChannel(src).WithHeader(&message.DropMaterializedViewMessageHeader{MaterializedViewId: 3}).WithBody(&message.DropMaterializedViewMessageBody{}).MustBuildMutable(), 10)
	require.Len(t, m.materializedInputs(src), 1)
	observe(m, message.NewDropCollectionMessageBuilderV1().WithVChannel(src).WithHeader(&message.DropCollectionMessageHeader{CollectionId: 1}).WithBody(&message.DropCollectionRequest{}).MustBuildMutable(), 11)
	require.Empty(t, m.materializedInputs(src))
	require.Equal(t, target, m.QueryMVCCChannel(target))
}

type transformEvents chan wal.TransformLogStreamEvent

func (events transformEvents) Handle(event wal.TransformLogStreamEvent) { events <- event }
func (events transformEvents) Close()                                   { close(events) }

func TestMaterializedTransformStream(t *testing.T) {
	m := &PChannelRecoveryManager{}
	b := boundInput{source: "source", start: 20, input: &materializedview.Input{Channel: "target", Partitions: map[int64]int64{10: 110}}}
	m.addInput("source", b)
	b = m.materializedInputs("source")[0]
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	summary.ObserveQueryBarrier("source", 50)
	stream := &materializedTransformStream{TransformLogStream: walsummary.NewStream(summary), manager: m}
	defer stream.Close()
	events := make(transformEvents, 4)
	opt := wal.TransformLogSubscriptionOption{VChannel: "target", EndTimeTick: 10}
	_, err := stream.Subscribe(t.Context(), opt)
	require.ErrorIs(t, err, wal.ErrTransformLogInvalidReadOption)
	opt.Handler = events
	sub, err := stream.Subscribe(t.Context(), opt)
	require.NoError(t, err)
	defer sub.Close()
	require.Equal(t, "target", sub.VChannel())
	select {
	case e := <-events:
		require.Equal(t, "target", e.VChannel)
		require.EqualValues(t, 10, e.SyncUp.TimeTick)
	case <-time.After(5 * time.Second):
		t.Fatal("bounded interval before creation did not complete")
	}

	received := make(transformEvents, 2)
	h := materializedTransformHandler{TransformLogEventHandler: received, manager: m, binding: b}
	keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}
	blocks := []*streamingpb.TransformDeleteBlock{{PartitionId: 10, PrimaryKeys: keys}, {PartitionId: common.AllPartitionsID, PrimaryKeys: keys}, {PartitionId: 11, PrimaryKeys: keys}, {PartitionId: 10}}
	entry := &streamingpb.TransformLogEntry{TimeTick: 41, Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{Blocks: blocks}}}
	h.Handle(wal.TransformLogStreamEvent{VChannel: "source", Entry: entry})
	got := <-received
	require.Equal(t, "target", got.VChannel)
	require.EqualValues(t, 41, got.Entry.TimeTick)
	projected := got.Entry.GetDelete().Blocks
	require.Len(t, projected, 2)
	require.EqualValues(t, 110, projected[0].PartitionId)
	require.Same(t, keys, projected[0].PrimaryKeys)
	require.EqualValues(t, common.AllPartitionsID, projected[1].PartitionId)
	require.EqualValues(t, 10, blocks[0].PartitionId)
	entry.GetDelete().Blocks = blocks[2:]
	h.Handle(wal.TransformLogStreamEvent{VChannel: "source", Entry: entry})
	got = <-received
	require.EqualValues(t, 41, got.Entry.TimeTick)
	require.Empty(t, got.Entry.GetDelete().Blocks)
}

func TestMaterializedReplicaCaptureAndLiveDelivery(t *testing.T) {
	const src, target = "p_1v0", "p_2v0"
	info := materializedview.NewTestDefinition(1, 2, 10, 20)
	state, err := materializedview.Bind(info, info.Schema)
	require.NoError(t, err)
	meta := &streamingpb.VChannelMeta{
		Vchannel: target, CreateCollectionTimeTick: 5, CheckpointTimeTick: 5, MaterializedView: state,
		State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
			CollectionId: 2,
			Partitions:   []*streamingpb.PartitionInfoOfVChannel{{PartitionId: 20, State: streamingpb.PartitionState_PARTITION_STATE_NORMAL}},
			Schemas:      []*streamingpb.CollectionSchemaOfVChannel{{Schema: info.Schema, State: streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL}},
		},
	}
	vc := NewVChannelViewFromMeta(meta)
	immutable := func(m message.MutableMessage, tt uint64) message.ImmutableMessage {
		return m.WithTimeTick(tt).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
	}
	keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{3, 9}}}}
	body := upsertfixture.Body(&message.InsertRequest{RowIDs: []int64{30, 90}, FieldsData: []*schemapb.FieldData{
		message.UpsertPrimaryKeyColumn(info.Schema.Fields[0], keys),
	}}, &message.DeleteRequest{PrimaryKeys: keys, PartitionID: 10})
	part := &message.PartitionSegmentAssignment{PartitionId: 10, Rows: 2}
	upsert := func(tt uint64) message.ImmutableMessage {
		return immutable(message.NewUpsertMessageBuilderV2().WithVChannel(src).
			WithHeader(&message.UpsertMessageHeader{CollectionId: 1, Partitions: []*message.PartitionSegmentAssignment{part}, DeleteRows: 2}).
			WithBody(body).MustBuildMutable(), tt)
	}
	before := upsert(4)
	part.MaterializedViewAssignments = []*messagespb.MaterializedViewInsertAssignment{{MaterializedViewId: 2, PartitionId: 20, SegmentAssignment: &message.SegmentAssignment{SegmentId: 42}}}
	created := immutable(message.NewCreateSegmentMessageBuilderV2().WithVChannel(target).WithHeader(&message.CreateSegmentMessageHeader{SegmentId: 42, PartitionId: 20}).WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable(), 6)
	b, tail, err := replicaMaterializedInput(t.Context(), vc, []message.ImmutableMessage{before, created, upsert(7)}, 7, captureGrowing)
	require.NoError(t, err)
	require.Len(t, tail, 2)
	require.Same(t, created, tail[0])
	require.Equal(t, []int64{90}, message.MustAsImmutableInsertMessageV1(tail[1]).MustBody().RowIDs)

	catalog := sncatalog.NewCataLog(nil)
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog), resource.OptChunkManager(cm))
	defer mockey.Mock(mockey.GetMethod(catalog, "ListVChannel")).Return([]*streamingpb.VChannelMeta{meta}, nil).Build().UnPatch()
	defer mockey.Mock(mockey.GetMethod(catalog, "ListSegmentAssignment")).Return(nil, nil).Build().UnPatch()
	query := &viewpb.QueryViewMeta{Vchannel: target, CollectionId: 2, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}}
	t.Run("writer falls back for source replay and live binding", func(t *testing.T) {
		q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(5), 5)
		defer q.Close()
		writer := newReplicaWriter(t, q, meta, 5, walsummary.NewManager(walsummary.ManagerConfig{}))
		defer q.BindWriter(writer)()
		registerReplicaGrowingManager(q, target)
		ch, _ := q.active.Get(target)
		batch := []message.ImmutableMessage{created, upsert(7)}
		q.buffer.Observe(batch, 10)
		require.NoError(t, q.Observe(batch, 10))

		var view walview.VChannelWALView
		require.NoError(t, q.capture(t.Context(), query, func(v walview.VChannelWALView) { view = v }))
		defer view.TransformLogStream.Close()
		require.NotNil(t, ch.binding)
		require.Equal(t, src, ch.binding.source)
		require.Len(t, view.SegmentSnapshot.Segments, 1)
		inserts := view.SegmentSnapshot.Segments[0].Data.InsertMessages
		require.Len(t, inserts, 1)
		require.Equal(t, []int64{90}, message.MustAsImmutableInsertMessageV1(inserts[0]).MustBody().RowIDs)

		handler := &replicaReplayEvents{done: make(chan struct{})}
		sub, err := view.TransformLogStream.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{
			VChannel: target, StartAfterTimeTick: view.DeleteReplayStartAfterTimeTick,
			EndTimeTick: view.BaseTransformTimeTick, Handler: handler,
		})
		require.NoError(t, err)
		defer sub.Close()
		select {
		case <-handler.done:
		case <-time.After(5 * time.Second):
			t.Fatal("writer did not replay source deletes")
		}
		require.Len(t, handler.events, 2)
		require.Equal(t, target, handler.events[0].VChannel)
		require.EqualValues(t, 7, handler.events[0].Entry.GetTimeTick())
		blocks := handler.events[0].Entry.GetDelete().GetBlocks()
		require.Len(t, blocks, 1)
		require.EqualValues(t, 20, blocks[0].PartitionId)
		require.True(t, proto.Equal(keys, blocks[0].PrimaryKeys))
		require.EqualValues(t, 10, handler.events[1].SyncUp.TimeTick)

		live := ch.binding
		require.True(t, view.CaptureQueryMetadata(t.Context(), query, func(walview.VChannelWALView) {}))
		require.Same(t, live, ch.binding)
		// Cancel after the WAL wait, before the new binding can be installed.
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		defer mockey.Mock(buildReplicaView).To(func(context.Context, *viewpb.QueryViewMeta, *VChannelView, map[int64]*streamingpb.SegmentAssignmentMeta, []message.ImmutableMessage, uint64) (walview.VChannelWALView, error) {
			cancel()
			return walview.VChannelWALView{}, nil
		}).Build().UnPatch()
		require.ErrorIs(t, q.capture(ctx, query, func(walview.VChannelWALView) { t.Fatal("installed canceled view") }), context.Canceled)
		require.Same(t, live, ch.binding)
	})

	q, manager := newTestReplicaQueries(t, nil)
	ch, _ := q.active.Get("v1")
	q.active.Remove("v1")
	q.active.Insert(target, ch)
	var view walview.VChannelWALView
	require.NoError(t, q.capture(t.Context(), query, func(v walview.VChannelWALView) { view = v }))
	defer view.TransformLogStream.Close()
	require.Equal(t, b.source, ch.binding.source)
	b = ch.binding
	require.True(t, view.CaptureQueryMetadata(t.Context(), query, func(v walview.VChannelWALView) {
		require.Nil(t, v.TransformLogStream)
	}))
	require.Same(t, b, ch.binding)
	replayed := make(transformEvents, 2)
	sub, err := view.TransformLogStream.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{VChannel: target, EndTimeTick: 10, Handler: replayed})
	require.NoError(t, err)
	defer sub.Close()
	require.Equal(t, target, sub.VChannel())
	select {
	case event := <-replayed:
		require.Equal(t, target, event.VChannel)
		require.EqualValues(t, 10, event.SyncUp.TimeTick)
	case <-time.After(5 * time.Second):
		t.Fatal("replica transform replay did not reach the captured prefix")
	}
	var events []walview.VChannelResourceEvent
	patch := mockey.Mock((*queryresource.Manager).ObserveEvent).To(func(_ context.Context, e walview.VChannelResourceEvent) {
		events = append(events, e)
	}).Build()
	defer patch.UnPatch()
	require.Same(t, manager, ch.resources)
	require.NoError(t, q.Observe([]message.ImmutableMessage{upsert(11)}, 12))
	require.Len(t, events, 2)
	require.EqualValues(t, 12, events[1].QueryBarrier.TimeTick)
	txn := message.AsImmutableTxnMessage(events[0].Message)
	require.NotNil(t, txn)
	require.Equal(t, target, txn.VChannel())
	require.Equal(t, 2, txn.Size())
	require.NoError(t, txn.RangeOver(func(m message.ImmutableMessage) error {
		if m.MessageType() == message.MessageTypeInsert {
			require.Equal(t, []int64{90}, message.MustAsImmutableInsertMessageV1(m).MustBody().RowIDs)
		} else {
			require.EqualValues(t, 20, message.MustAsImmutableDeleteMessageV1(m).MustBody().PartitionID)
		}
		return nil
	}))
	part.MaterializedViewAssignments = nil
	require.Error(t, q.Observe([]message.ImmutableMessage{upsert(13)}, 14))
	require.EqualValues(t, 12, q.through)
	require.Len(t, events, 2)
	_, _, err = replicaMaterializedInput(t.Context(), vc, []message.ImmutableMessage{upsert(13)}, 14, captureGrowing)
	require.Error(t, err)
	_, rows, err := replicaMaterializedInput(t.Context(), vc, []message.ImmutableMessage{upsert(13)}, 14, captureSchema)
	require.NoError(t, err)
	require.Empty(t, rows)

	create := immutable(message.NewCreatePartitionMessageBuilderV1().WithVChannel(src).
		WithHeader(&message.CreatePartitionMessageHeader{
			CollectionId: 1, PartitionId: 11,
			MaterializedViewPartitions: []*messagespb.MaterializedViewPartitionCreation{{MaterializedViewId: 2, TargetPartitionId: 21}},
		}).WithBody(&message.CreatePartitionRequest{}).MustBuildMutable(), 15)
	drop := immutable(message.NewDropPartitionMessageBuilderV1().WithVChannel(src).
		WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1, PartitionId: 11}).WithBody(&message.DropPartitionRequest{}).MustBuildMutable(), 16)
	require.NoError(t, q.Observe([]message.ImmutableMessage{create}, 15))
	require.EqualValues(t, 21, message.MustAsImmutableCreatePartitionMessageV1(events[2].Message).Header().PartitionId)
	require.EqualValues(t, 21, b.input.Partitions[11])
	require.NotContains(t, b.deletePartitions, int64(11))
	require.NoError(t, q.Observe([]message.ImmutableMessage{drop}, 16))
	require.EqualValues(t, 21, message.MustAsImmutableDropPartitionMessageV1(events[4].Message).Header().PartitionId)
	require.NotContains(t, b.input.Partitions, int64(11))

	retire := func(id int64, tt uint64) message.ImmutableMessage {
		return immutable(message.NewDropMaterializedViewMessageBuilderV1().WithVChannel(src).
			WithHeader(&message.DropMaterializedViewMessageHeader{MaterializedViewId: id}).WithBody(&message.DropMaterializedViewMessageBody{}).MustBuildMutable(), tt)
	}
	require.NoError(t, q.Observe([]message.ImmutableMessage{retire(3, 17), retire(2, 18), upsert(19)}, 20))
	require.Len(t, events, 8)
	require.Equal(t, message.MessageTypeDropCollection, events[6].Message.MessageType())
	require.Equal(t, target, events[6].Message.VChannel())
	require.EqualValues(t, 20, events[7].QueryBarrier.TimeTick)
}

func TestMaterializedCreateReplayFailure(t *testing.T) {
	info := materializedview.NewTestDefinition(1, 2, 10, 20)
	m, err := NewPChannelRecoveryManager(PChannelManagerConfig{PChannel: "p", Runtime: moduleapi.Runtime{Scheduler: &recordingVChannelScheduler{}}})
	require.NoError(t, err)
	defer m.Close()
	replay := func(id int64) {
		msg := message.NewCreateMaterializedViewMessageBuilderV1().WithVChannel("p_1v0").
			WithHeader(&message.CreateMaterializedViewMessageHeader{MaterializedViewId: id}).
			WithBody(&message.CreateMaterializedViewMessageBody{MaterializedViewInfo: info}).
			MustBuildMutable().WithTimeTick(5).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(5))
		owner := message.NewOwnedImmutableMessage(msg, nil)
		defer owner.Release()
		h := owner.Clone()
		defer h.Release()
		require.Error(t, m.ObserveMessage(t.Context(), h))
		require.True(t, h.IsPoisoned())
		require.Empty(t, m.materializedInputs("p_1v0"))
	}
	replay(3) // inconsistent header
	replay(2) // missing source
}
