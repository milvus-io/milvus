package vchannel

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/l0materializer"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	upsertfixture "github.com/milvus-io/milvus/pkg/v3/streaming/util/message/testutils"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

func trackVChannelMessage(t *testing.T, module *VChannelRecoveryModule, tracker *messageack.Tracker, raw message.ImmutableMessage) {
	t.Helper()
	owner := tracker.Track(raw)
	defer owner.Release()
	handle := owner.Clone()
	defer handle.Release()
	require.NoError(t, module.summaryManager.ObserveForRecovery(t.Context(), raw))
	ok, err := module.ObserveMessage(t.Context(), handle)
	require.NoError(t, err)
	require.True(t, ok)
}

func largeUpsert(tt uint64) message.ImmutableMessage {
	const rows, dim = 128, 512
	ids := make([]int64, rows)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	insert := &msgpb.InsertRequest{
		Version: msgpb.InsertDataVersion_ColumnBased, CollectionID: 1, PartitionID: 10, NumRows: rows, RowIDs: ids,
		FieldsData: []*schemapb.FieldData{
			{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids}}}}},
			{FieldId: 101, Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: dim, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, rows*dim)}}}}},
		},
	}
	deletion := &msgpb.DeleteRequest{CollectionID: 1, PartitionID: -1, NumRows: rows, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}}}
	return message.NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(&message.UpsertMessageHeader{
		CollectionId: 1, DeleteRows: rows, Partitions: []*message.PartitionSegmentAssignment{{PartitionId: 10, Rows: rows, BinarySize: rows * dim * 4, SegmentAssignment: &message.SegmentAssignment{SegmentId: 1}}},
	}).WithBody(upsertfixture.Body(insert, deletion)).MustBuildMutable().WithTimeTick(tt).
		WithLastConfirmed(rmq.NewRmqID(int64(tt - 1))).IntoImmutableMessage(rmq.NewRmqID(int64(tt)))
}

// Regression for #55439: an unpublished L1 must not keep already persisted
// Upsert vectors alive through the L0 consumer or the recovery tracker.
func TestGrowingPacksReleaseLargeUpsertsBeforeFinalL1Commit(t *testing.T) {
	scheduler := &recordingVChannelScheduler{}
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	meta := restoreSchemaTestMeta()
	meta.CollectionInfo.Schemas[1].Schema.Fields = []*schemapb.FieldSchema{
		{FieldID: 0, Name: "row_id", DataType: schemapb.DataType_Int64},
		{FieldID: 1, Name: "timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "512"}}},
	}
	l1 := newMaterializationBlockerMeta(1, 40, false)
	l1.CollectionId, l1.PartitionId, l1.SchemaVersion = 1, 10, 1
	l1.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING
	lifecycle := segment.NewSegmentLifecycleWriter(nil, 1)
	published := mockey.Mock(mockey.GetMethod(lifecycle, "PersistGrowingSegment")).Return(nil).Build()
	defer published.UnPatch()
	defer mockey.Mock(mockey.GetMethod(lifecycle, "CommitL1SegmentWithTransformStart")).Return(&viewpb.DataVersion{StreamingVersion: 1}, nil).Build().UnPatch()
	var ticks []uint64
	defer mockey.Mock((*l0materializer.SyncMaterializer).Materialize).To(func(_ context.Context, req l0materializer.MaterializeRequest) error {
		for _, entry := range req.Entries {
			require.Len(t, entry.GetDelete().GetBlocks()[0].GetPrimaryKeys().GetIntId().GetData(), 128)
			ticks = append(ticks, entry.GetTimeTick())
		}
		return nil
	}).Build().UnPatch()
	m, err := NewModule(ModuleConfig{
		PChannel: "p1", VChannel: "v1", VChannelMeta: meta, SummaryManager: summary,
		Segments: map[int64]*streamingpb.SegmentAssignmentMeta{1: l1}, SegmentLifecycle: lifecycle,
		SegmentPackWriter: segment.NewBulkPackWriter(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())), allocator.NewLocalAllocator(1, 10000), nil),
		L0Materializer:    &l0materializer.SyncMaterializer{}, L0MaterializeBytes: 1,
		Runtime: moduleapi.Runtime{Scheduler: scheduler},
	})
	require.NoError(t, err)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	var want []uint64
	for tt := uint64(100); tt < 132; tt++ {
		raw := largeUpsert(tt)
		require.GreaterOrEqual(t, raw.EstimateSize(), 256<<10)
		trackVChannelMessage(t, m, tracker, raw)
		require.Equal(t, 1, tracker.Pending())
		m.RequestPersistThroughUnderPressure(tt)
		require.Len(t, scheduler.tasks, 1)
		require.NoError(t, scheduler.tasks[0].Execute(t.Context()))
		scheduler.tasks = nil
		require.Zero(t, tracker.Pending())
		require.Equal(t, tt, tracker.CompletedPoint().TimeTick)
		require.Zero(t, m.l0Materializer.MaterializedTimeTick())
		require.False(t, m.l0Materializer.HasPendingMaterializeTask())
		want = append(want, tt)
	}
	require.Empty(t, ticks)
	require.Equal(t, len(want), published.Times())
	require.Less(t, summary.TransformStats("v1", 0, 131).UpperBytes, uint64(32<<10))
	_, blocked := m.segments[1].L1MaterializationBlockerTimeTick()
	require.True(t, blocked)
	flush := message.NewFlushMessageBuilderV2().WithVChannel("v1").WithHeader(&message.FlushMessageHeader{SegmentId: 1}).WithBody(&message.FlushMessageBody{}).MustBuildMutable().WithTimeTick(140).WithLastConfirmed(rmq.NewRmqID(131)).IntoImmutableMessage(rmq.NewRmqID(140))
	trackVChannelMessage(t, m, tracker, flush)
	require.Len(t, scheduler.tasks, 1)
	for i := 0; i < len(scheduler.tasks); i++ {
		require.LessOrEqual(t, i, len(want))
		require.NoError(t, scheduler.tasks[i].Execute(t.Context()))
	}
	require.Equal(t, want, ticks)
	require.GreaterOrEqual(t, m.l0Materializer.MaterializedTimeTick(), uint64(131))
	require.Zero(t, tracker.Pending())
}

func TestConcurrentSegmentPublicationAndCreation(t *testing.T) {
	scheduler := &recordingVChannelScheduler{}
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	m, err := NewModule(ModuleConfig{
		PChannel: "p1", VChannel: "v1", VChannelMeta: restoreSchemaTestMeta(),
		SummaryManager: summary, Runtime: moduleapi.Runtime{Scheduler: scheduler}, L0MaterializeBytes: 1,
		Segments: map[int64]*streamingpb.SegmentAssignmentMeta{1: newMaterializationBlockerMeta(1, 40, false)},
	})
	require.NoError(t, err)
	old := newMaterializationBlockerMeta(1, 40, true)
	m.segments[1] = segment.NewSegmentViewFromMetaWithConfig(old, nil, m.segmentViewConfig())
	captured, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var syncBound func(*l0materializer.L0Materializer, uint64, uint64) bool
	defer mockey.Mock((*l0materializer.L0Materializer).SyncMaterializeUpperBound).Origin(&syncBound).To(func(l *l0materializer.L0Materializer, seq, bound uint64) bool {
		if bound == math.MaxUint64 {
			close(captured)
			select {
			case <-resume:
			case <-t.Context().Done():
				return false
			}
		}
		return syncBound(l, seq, bound)
	}).Build().UnPatch()
	go func() { defer close(done); m.SegmentDataUpdated(1, m.segments[1]) }()
	select {
	case <-captured:
	case <-time.After(5 * time.Second):
		t.Fatal("final publication did not capture L")
	}
	raw := pkStateImmutable(message.NewCreateSegmentMessageBuilderV2().WithVChannel("v1").WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 2}).WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable(), 50)
	trackVChannelMessage(t, m, messageack.NewTracker(utility.WALCheckpoint{}, nil, nil), raw)
	close(resume)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("publication deadlocked")
	}
	require.EqualValues(t, 50, m.l1MaterializeUpperBoundLocked())
	observeVChannelDelete(t, m, "v1", 100, summary)
	require.False(t, m.l0Materializer.HasPendingMaterializeTask())
}

type immediateTaskScheduler struct{ t *testing.T }

func (s immediateTaskScheduler) Submit(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
	require.NoError(s.t, task.Execute(s.t.Context()))
	return recordingVChannelTaskHandle{}
}

func TestLegacyCoverageFloorAndSynchronousContinuation(t *testing.T) {
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	summary.InitLastAcked(50)
	runtime := moduleapi.Runtime{Scheduler: immediateTaskScheduler{t}}
	writer := mockey.Mock((*l0materializer.SyncMaterializer).Materialize).Return(nil).Build()
	defer writer.UnPatch()
	manager, err := NewPChannelRecoveryManager(PChannelManagerConfig{
		PChannel: "p1", SummaryManager: summary, Runtime: runtime, L0Materializer: &l0materializer.SyncMaterializer{}, L0MaterializeRows: 1,
		VChannelMetas: map[string]*streamingpb.VChannelMeta{"v1": restoreSchemaTestMeta()},
	})
	require.NoError(t, err)
	defer manager.Close()
	m := manager.Module("v1")
	require.EqualValues(t, 50, m.l0Materializer.MaterializedTimeTick())
	require.Zero(t, m.vchannelView.PersistedMaterializedTimeTick())
	// Hold all three rows until the flush to exercise synchronous continuation.
	m.l0Materializer.SetMaterializeUpperBound(50)
	for _, tt := range []uint64{70, 80, 90} {
		observeVChannelDelete(t, m, "v1", tt, summary)
	}
	require.Zero(t, writer.Times())
	flush := pkStateImmutable(message.NewManualFlushMessageBuilderV2().WithVChannel("v1").WithHeader(&message.ManualFlushMessageHeader{}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable(), 100)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	trackVChannelMessage(t, m, tracker, flush)
	m.l0Materializer.SetMaterializeUpperBound(math.MaxUint64)
	require.Equal(t, 3, writer.Times())
	require.EqualValues(t, 100, tracker.CompletedPoint().TimeTick)
	require.EqualValues(t, 100, m.vchannelView.MaterializedTimeTick())
}

func TestNewCollectionOnExistingPChannel(t *testing.T) {
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	summary.InitLastAcked(50)
	manager, err := NewPChannelRecoveryManager(PChannelManagerConfig{PChannel: "p1", SummaryManager: summary, Runtime: moduleapi.Runtime{Scheduler: immediateTaskScheduler{t}}})
	require.NoError(t, err)
	defer manager.Close()
	raw := pkStateCreateCollection(t, 70)
	summary.ObserveMessage(t.Context(), raw)
	owner := message.NewOwnedImmutableMessage(raw, nil)
	handle := owner.Clone()
	require.NoError(t, manager.ObserveMessage(t.Context(), handle))
	handle.Release()
	owner.Release()
	m := manager.Module(raw.VChannel())
	require.EqualValues(t, 70, m.l0Materializer.MaterializedTimeTick())
	require.EqualValues(t, 70, m.vchannelView.MaterializedTimeTick())
	require.Zero(t, m.vchannelView.PersistedMaterializedTimeTick())
	persistDirtySnapshots(m)
	require.EqualValues(t, 70, m.vchannelView.PersistedMaterializedTimeTick())
	manager.RequestL0BacklogThrough("missing", 100)
	flush := pkStateImmutable(message.NewManualFlushMessageBuilderV2().WithVChannel(raw.VChannel()).WithHeader(&message.ManualFlushMessageHeader{}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable(), 100)
	trackVChannelMessage(t, m, messageack.NewTracker(utility.WALCheckpoint{}, nil, nil), flush)
	require.EqualValues(t, 100, m.vchannelView.MaterializedTimeTick())
}

func TestDropRestartRetiresHistoryAndProtectsAgainstLostM(t *testing.T) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	runtime := moduleapi.Runtime{Scheduler: immediateTaskScheduler{t}}
	open := func(term int64) *walsummary.Manager {
		summary := walsummary.NewManager(walsummary.ManagerConfig{PChannel: "p1", Term: term, Store: walsummary.NewStore(cm, "p1", term), Runtime: runtime})
		require.NoError(t, summary.Restore(ctx))
		return summary
	}
	summary := open(1)
	summary.InitLastAcked(30)
	defer mockey.Mock((*l0materializer.SyncMaterializer).Materialize).Return(nil).Build().UnPatch()
	m, err := NewModule(ModuleConfig{
		PChannel: "p1", VChannel: "v1", VChannelMeta: &streamingpb.VChannelMeta{
			Vchannel: "v1", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, CheckpointTimeTick: 30,
			CollectionInfo: &streamingpb.CollectionInfoOfVChannel{CollectionId: 1},
		}, Runtime: runtime,
		L0Materializer: &l0materializer.SyncMaterializer{}, SummaryManager: summary,
	})
	require.NoError(t, err)
	observeVChannelDelete(t, m, "v1", 40, summary)
	drop := pkStateImmutable(message.NewDropCollectionMessageBuilderV1().WithVChannel("v1").WithHeader(&message.DropCollectionMessageHeader{CollectionId: 1}).WithBody(&msgpb.DropCollectionRequest{}).MustBuildMutable(), 50)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	trackVChannelMessage(t, m, tracker, drop)
	require.EqualValues(t, 50, tracker.CompletedPoint().TimeTick)
	summary.RequestFlushThrough(50)
	require.Len(t, summary.Manifest().Chunks, 1)
	snapshots := m.ConsumeDirtySnapshots()
	require.Len(t, snapshots, 1)
	meta := snapshots[0].Payload().(*streamingpb.VChannelMeta)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED, meta.State)
	require.EqualValues(t, 50, meta.TransformMaterializedTimeTick)
	snapshots[0].MarkPersisted()

	restored := open(2)
	restored.InitLastAcked(50)
	manager, err := NewPChannelRecoveryManager(PChannelManagerConfig{
		PChannel: "p1", Runtime: runtime, SummaryManager: restored,
		VChannelMetas: map[string]*streamingpb.VChannelMeta{"v1": meta},
	})
	require.NoError(t, err)
	defer manager.Close()
	cleanup := moduleapi.CleanupContext{PhysicalTimeTick: 51, SummaryRetired: restored.CanCleanupVChannel}
	require.Empty(t, manager.ConsumeCleanupSnapshots(cleanup))
	require.NoError(t, restored.GCOnce(ctx))
	require.Empty(t, restored.Manifest().Chunks)
	deletes := manager.ConsumeCleanupSnapshots(cleanup)
	require.Len(t, deletes, 1)
	require.Equal(t, moduleapi.SnapshotOpDelete, deletes[0].Op())
	deletes[0].MarkPersisted()
	require.Nil(t, manager.Module("v1"))

	// Retired history beyond recovered M must stop materialization.
	// The initial coverage floor stays at 30 even after retiring the last chunk.
	retired := open(3)
	retired.InitLastAcked(50)
	require.EqualValues(t, 30, retired.InitialCoverageFloor())
	require.EqualValues(t, 40, retired.Manifest().TransformFastForwardTimeTick["v1"])
	scheduler := &recordingVChannelScheduler{}
	stale, err := NewModule(ModuleConfig{PChannel: "p1", VChannel: "v1", VChannelMeta: restoreSchemaTestMeta(), SummaryManager: retired, Runtime: moduleapi.Runtime{Scheduler: scheduler}})
	require.NoError(t, err)
	flush := pkStateImmutable(message.NewManualFlushMessageBuilderV2().WithVChannel("v1").WithHeader(&message.ManualFlushMessageHeader{}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable(), 60)
	owner := tracker.Track(flush)
	dispatch := owner.Clone()
	require.NoError(t, retired.ObserveForRecovery(ctx, flush))
	observed, err := stale.ObserveMessage(ctx, dispatch)
	dispatch.Release()
	require.NoError(t, err)
	require.True(t, observed)
	require.Len(t, scheduler.tasks, 1)
	err = scheduler.tasks[0].Execute(ctx)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.False(t, errors.Is(err, nodescheduler.ErrDelay))
	require.True(t, owner.IsPoisoned())
	owner.Release()
	require.EqualValues(t, 30, stale.l0Materializer.MaterializedTimeTick())
	require.EqualValues(t, 50, tracker.CompletedPoint().TimeTick)
	require.Equal(t, 1, tracker.Pending())
	stale.RequestL0BacklogThrough(60)
	require.False(t, stale.l0Materializer.HasPendingMaterializeTask())
	require.Len(t, scheduler.tasks, 1)
}

func TestVChannelExplicitRequestsSplitQueuedDeletes(t *testing.T) {
	for name, build := range map[string]func() message.MutableMessage{
		"SnapshotBarrier": func() message.MutableMessage {
			return message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"v1"}, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast().WithBroadcastID(42).SplitIntoMutableMessage()[0]
		},
		"ManualFlush": func() message.MutableMessage {
			return message.NewManualFlushMessageBuilderV2().WithVChannel("v1").WithHeader(&message.ManualFlushMessageHeader{}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable()
		},
		"FlushAll": func() message.MutableMessage {
			return message.NewFlushAllMessageBuilderV2().WithVChannel("v1").WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).MustBuildMutable()
		},
		"DropCollection": func() message.MutableMessage {
			return message.NewDropCollectionMessageBuilderV1().WithVChannel("v1").WithHeader(&message.DropCollectionMessageHeader{}).WithBody(&msgpb.DropCollectionRequest{}).MustBuildMutable()
		},
		"DropPartition": func() message.MutableMessage {
			return message.NewDropPartitionMessageBuilderV1().WithVChannel("v1").WithHeader(&message.DropPartitionMessageHeader{PartitionId: 10}).WithBody(&msgpb.DropPartitionRequest{}).MustBuildMutable()
		},
		"TruncateCollection": func() message.MutableMessage {
			return message.NewTruncateCollectionMessageBuilderV2().WithVChannel("v1").WithHeader(&message.TruncateCollectionMessageHeader{}).WithBody(&message.TruncateCollectionMessageBody{}).MustBuildMutable()
		},
		"AlterWAL": func() message.MutableMessage {
			return message.NewAlterWALMessageBuilderV2().WithVChannel("v1").WithHeader(&message.AlterWALMessageHeader{}).WithBody(&message.AlterWALMessageBody{}).MustBuildMutable()
		},
		"CreateSnapshot": func() message.MutableMessage {
			return message.NewCreateSnapshotMessageBuilderV2().WithVChannel("v1").WithHeader(&message.CreateSnapshotMessageHeader{}).WithBody(&message.CreateSnapshotMessageBody{}).MustBuildMutable()
		},
	} {
		t.Run(name, func(t *testing.T) {
			scheduler := &recordingVChannelScheduler{}
			summary := walsummary.NewManager(walsummary.ManagerConfig{})
			m, err := NewModule(ModuleConfig{
				PChannel: "p1", VChannel: "v1", VChannelMeta: restoreSchemaTestMeta(),
				Runtime: moduleapi.Runtime{Scheduler: scheduler}, SummaryManager: summary,
				L0Materializer: &l0materializer.SyncMaterializer{},
			})
			require.NoError(t, err)
			var targets, deletes []uint64
			defer mockey.Mock((*l0materializer.SyncMaterializer).Materialize).To(func(_ context.Context, req l0materializer.MaterializeRequest) error {
				require.Len(t, req.Entries, 1)
				targets = append(targets, req.TargetTimeTick)
				deletes = append(deletes, req.Entries[0].GetTimeTick())
				return nil
			}).Build().UnPatch()
			tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
			observeVChannelDelete(t, m, "v1", 100, summary)
			m.RequestL0BacklogThrough(100) // Hold an earlier task while the requests queue.
			observeVChannelDelete(t, m, "v1", 110, summary)
			boundary := pkStateImmutable(build(), 120)
			trackVChannelMessage(t, m, tracker, boundary)
			wantTargets := []uint64{100, 120}
			wantDeletes := []uint64{100, 110}
			if boundary.MessageType() != message.MessageTypeDropCollection {
				observeVChannelDelete(t, m, "v1", 130, summary)
				trackVChannelMessage(t, m, tracker, pkStateImmutable(build(), 140))
				observeVChannelDelete(t, m, "v1", 150, summary)
				wantTargets = append(wantTargets, 140)
				wantDeletes = append(wantDeletes, 130)
			}
			require.Equal(t, len(wantTargets)-1, tracker.Pending())
			for i, through := range wantTargets {
				require.Len(t, scheduler.tasks, i+1)
				require.NoError(t, scheduler.tasks[i].Execute(t.Context()))
				if i > 0 {
					require.Equal(t, through, tracker.CompletedPoint().TimeTick)
				}
			}
			require.Zero(t, tracker.Pending())
			require.Equal(t, wantTargets, targets)
			require.Equal(t, wantDeletes, deletes)
			require.Len(t, scheduler.tasks, len(wantTargets), "the small tail must not be forced")
		})
	}
}
