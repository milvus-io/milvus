package recovery

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storage"
	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/l0materializer"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

type retainingRecoveryModule struct {
	message message.ImmutableMessage
	handle  message.RetainedImmutableMessage
}

func installManager(t *testing.T, storage *recoveryStorageImpl) *vchannel.PChannelRecoveryManager {
	t.Helper()
	manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
		PChannel: storage.channel.Name,
		Runtime: moduleapi.Runtime{
			Scheduler: storage.taskScheduler,
			Notifier:  storage,
		},
	})
	require.NoError(t, err)
	storage.vchannelManager = manager
	storage.installCheckpoint(storage.checkpoint)
	t.Cleanup(manager.Close)
	return manager
}

func installRetainingManager(t *testing.T, storage *recoveryStorageImpl, retained *retainingRecoveryModule) {
	t.Helper()
	installManager(t, storage)
	mock := mockey.Mock((*vchannel.PChannelRecoveryManager).ObserveMessage).To(func(
		_ *vchannel.PChannelRecoveryManager,
		_ context.Context,
		retainedMessage message.RetainedImmutableMessage,
	) error {
		retained.message = retainedMessage.Message()
		retained.handle = retainedMessage.Clone()

		return nil
	}).Build()
	t.Cleanup(func() { mock.UnPatch() })
}

func TestDataScannerReleasesOwnerAfterAllModulesObserve(t *testing.T) {
	checkpoint := &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  10,
	}
	scheduler := nodescheduler.New(1)
	t.Cleanup(scheduler.Close)
	storage := newRecoveryStorage(
		types.PChannelInfo{Name: "test-pchannel"},
		checkpoint,
		WithNodeScheduler(scheduler), WithWriterCatalog(testRecoveryWriter{}),
	)
	t.Cleanup(storage.metrics.Close)
	module := &retainingRecoveryModule{}
	installRetainingManager(t, storage, module)
	msg := newAckTestRecoveryBarrier(t, 20, 2)

	storage.observeMessage(context.Background(), msg)

	require.NotNil(t, module.message)
	require.NotNil(t, module.handle)
	assert.Equal(t, msg.TimeTick(), module.handle.Message().TimeTick())
	point := storage.ackTracker.CompletedPoint()
	assert.Equal(t, uint64(10), point.TimeTick)

	module.handle.Release()
	point = storage.ackTracker.CompletedPoint()
	require.True(t, msg.LastConfirmedMessageID().EQ(point.MessageID))
	assert.Equal(t, msg.TimeTick(), point.TimeTick)
}

func TestBroadcastDataMessageCompletesAfterConsumersAndCoordinatorAck(t *testing.T) {
	checkpoint := &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  10,
	}
	storage := newTestRecoveryStorage(t, checkpoint)
	t.Cleanup(storage.metrics.Close)
	module := &retainingRecoveryModule{}
	installRetainingManager(t, storage, module)
	t.Cleanup(storage.broadcastAck.Close)
	events := make(chan uint64, 1)
	release := make(chan struct{})
	storage.broadcastAck.ack = func(ctx context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
		events <- msg.TimeTick()
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	msg := newBroadcastAckMessage(t, message.NewCreateCollectionMessageBuilderV1().
		WithBroadcast([]string{"test-vchannel"}).
		WithHeader(&message.CreateCollectionMessageHeader{CollectionId: 1}).
		WithBody(&msgpb.CreateCollectionRequest{}))
	storage.observeMessage(context.Background(), msg)
	require.NotNil(t, module.handle)
	require.Empty(t, events)
	assert.Equal(t, uint64(10), storage.ackTracker.CompletedPoint().TimeTick)
	module.handle.Release()
	require.Equal(t, msg.TimeTick(), awaitAckEvent(t, events))
	assert.Equal(t, uint64(10), storage.ackTracker.CompletedPoint().TimeTick)
	close(release)
	require.Eventually(t, func() bool { return storage.ackTracker.CompletedPoint().TimeTick == msg.TimeTick() }, time.Second, time.Millisecond)
}

func TestReplayDoesNotRegressCheckpoint(t *testing.T) {
	checkpoint := &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(3), TimeTick: 30}
	storage := newTestRecoveryStorage(t, checkpoint)
	t.Cleanup(storage.metrics.Close)

	storage.observeMessage(context.Background(), newAckTestRecoveryBarrier(t, 20, 2))
	completed := storage.ackTracker.CompletedPoint()
	assert.True(t, checkpoint.MessageID.EQ(completed.MessageID))
	assert.Equal(t, checkpoint.TimeTick, completed.TimeTick)
}

func TestPersistRetryKeepsFrozenCheckpointAndSchedulesAckFollowUp(t *testing.T) {
	checkpoint := &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  10,
	}
	scheduler := nodescheduler.New(1)
	t.Cleanup(scheduler.Close)
	storage := newRecoveryStorage(
		types.PChannelInfo{Name: "test-pchannel"},
		checkpoint,
		WithNodeScheduler(scheduler), WithWriterCatalog(testRecoveryWriter{}),
	)
	t.Cleanup(storage.metrics.Close)
	storage.SetLogger(mlog.With())
	module := &retainingRecoveryModule{}
	installRetainingManager(t, storage, module)
	first := newAckTestRecoveryBarrier(t, 20, 2)
	storage.observeMessage(context.Background(), first)
	module.handle.Release()
	assert.Equal(t, uint64(20), storage.ackTracker.CompletedPoint().TimeTick)

	var attempts []*streamingpb.WALCheckpoint
	persistErr := errors.New("checkpoint persistence failed")
	mock := mockey.Mock((*recoveryStorageImpl).saveRecoverySnapshot).To(func(
		_ *recoveryStorageImpl,
		_ context.Context,
		snapshot *metastore.WALRecoverySnapshot,
	) error {
		attempts = append(attempts, proto.Clone(snapshot.ConsumeCheckpoint).(*streamingpb.WALCheckpoint))
		if len(attempts) == 1 {
			return persistErr
		}
		return nil
	}).Build()
	defer mock.UnPatch()

	err := storage.persistDirtySnapshot(context.Background(), mlog.DebugLevel)
	require.ErrorIs(t, err, persistErr)
	require.NotNil(t, storage.pendingPersistSnapshot)
	assert.Equal(t, uint64(20), storage.pendingPersistSnapshot.Checkpoint.TimeTick)
	firstEndOffset := uint64(first.EstimateSize())
	assert.Equal(t, firstEndOffset, storage.pendingPersistSnapshot.LogicalEndOffset)
	assert.Equal(t, uint64(1), storage.pendingPersistSnapshot.LogicalEndMessageCount)

	second := newAckTestRecoveryBarrier(t, 30, 3)
	storage.observeMessage(context.Background(), second)
	module.handle.Release()
	assert.Equal(t, uint64(30), storage.ackTracker.CompletedPoint().TimeTick)

	require.NoError(t, storage.persistDirtySnapshot(context.Background(), mlog.DebugLevel))
	require.Len(t, attempts, 2)
	assert.True(t, proto.Equal(attempts[0], attempts[1]))
	assert.Nil(t, storage.pendingPersistSnapshot)
	metrics := storage.Metrics()
	assert.Equal(t, uint64(second.EstimateSize()), metrics.RecoveryTailBytes)
	assert.Zero(t, metrics.BlockingBytes)
	assert.Equal(t, uint64(second.EstimateSize()), metrics.PublishLagBytes)
	assert.Equal(t, uint64(1), storage.tailController.Snapshot().PublishedMessages)
	assert.Equal(t, uint64(1), storage.tailController.Snapshot().RecoveryTailMessages)

	followUp := storage.consumeDirtySnapshot()
	require.NotNil(t, followUp)
	assert.Equal(t, uint64(30), followUp.Checkpoint.TimeTick)
	assert.True(t, second.LastConfirmedMessageID().EQ(followUp.Checkpoint.MessageID))
	assert.Equal(t, firstEndOffset+uint64(second.EstimateSize()), followUp.LogicalEndOffset)
	assert.Equal(t, uint64(2), followUp.LogicalEndMessageCount)
}

func TestPersistBatchMarksModuleSnapshotsAfterCompoundCommit(t *testing.T) {
	checkpoint := &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  10,
	}
	storage := newTestRecoveryStorage(t, checkpoint)
	t.Cleanup(storage.metrics.Close)
	storage.SetLogger(mlog.With())

	events := make([]string, 0, 2)
	dirtySnapshot := &orderedDirtySnapshot{
		moduleName: moduleapi.ModuleNameSegment,
		key:        moduleapi.SnapshotKey{SegmentID: 1},
		op:         moduleapi.SnapshotOpUpsert,
		payload:    &streamingpb.SegmentAssignmentMeta{SegmentId: 1},
		markPersisted: func() {
			events = append(events, "mark-module-persisted")
		},
	}
	storage.pendingPersistSnapshot = &dirtyPersistSnapshot{
		Checkpoint:       checkpoint.Clone(),
		CheckpointDirty:  true,
		ModuleDirtySnaps: []moduleapi.DirtySnapshot{dirtySnapshot},
	}

	compoundMock := mockey.Mock((*recoveryStorageImpl).saveRecoverySnapshot).To(func(
		*recoveryStorageImpl,
		context.Context,
		*metastore.WALRecoverySnapshot,
	) error {
		events = append(events, "persist-compound")
		return nil
	}).Build()
	defer compoundMock.UnPatch()

	require.NoError(t, storage.persistDirtySnapshot(context.Background(), mlog.DebugLevel))
	assert.Equal(t, []string{"persist-compound", "mark-module-persisted"}, events)
}

func TestBuildRecoverySnapshotBatchesModuleMutations(t *testing.T) {
	checkpoint := &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  10,
		Term:      3,
	}
	storage := newTestRecoveryStorage(t, checkpoint)
	t.Cleanup(storage.metrics.Close)

	vchannel := func(name string) *streamingpb.VChannelMeta {
		return &streamingpb.VChannelMeta{Vchannel: name, CollectionInfo: &streamingpb.CollectionInfoOfVChannel{}}
	}
	dirty := []moduleapi.DirtySnapshot{
		newOrderedDirtySnapshot(moduleapi.ModuleNameVChannel, moduleapi.SnapshotKey{VChannel: "v1"}, moduleapi.SnapshotOpUpsert, vchannel("v1")),
		newOrderedDirtySnapshot(moduleapi.ModuleNameVChannel, moduleapi.SnapshotKey{VChannel: "v2"}, moduleapi.SnapshotOpUpsertBase, vchannel("v2")),
		newOrderedDirtySnapshot(moduleapi.ModuleNameVChannel, moduleapi.SnapshotKey{VChannel: "v3"}, moduleapi.SnapshotOpDelete, vchannel("v3")),
		newOrderedDirtySnapshot(moduleapi.ModuleNameSegment, moduleapi.SnapshotKey{SegmentID: 1}, moduleapi.SnapshotOpUpsert, &streamingpb.SegmentAssignmentMeta{SegmentId: 1}),
		newOrderedDirtySnapshot(moduleapi.ModuleNameSegment, moduleapi.SnapshotKey{SegmentID: 2}, moduleapi.SnapshotOpDelete, &streamingpb.SegmentAssignmentMeta{SegmentId: 2}),
	}

	snapshot, err := storage.buildRecoverySnapshot(&dirtyPersistSnapshot{
		Checkpoint:       checkpoint,
		CheckpointDirty:  false,
		ModuleDirtySnaps: dirty,
	})
	require.NoError(t, err)
	assert.Contains(t, snapshot.VChannels, "v1")
	assert.Contains(t, snapshot.VChannelBaseMetas, "v2")
	assert.Contains(t, snapshot.RemovedVChannels, "v3")
	assert.Contains(t, snapshot.SegmentAssignments, int64(1))
	assert.Equal(t, []int64{2}, snapshot.RemovedSegmentIDs)
	assert.Nil(t, snapshot.ConsumeCheckpoint)
}

func TestPersistDirtySnapshotRejectsInvalidPayloadBeforeSave(t *testing.T) {
	checkpoint := &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  10,
	}
	storage := newTestRecoveryStorage(t, checkpoint)
	t.Cleanup(storage.metrics.Close)
	storage.SetLogger(mlog.With())
	storage.pendingPersistSnapshot = &dirtyPersistSnapshot{
		Checkpoint: checkpoint,
		ModuleDirtySnaps: []moduleapi.DirtySnapshot{
			newOrderedDirtySnapshot(
				moduleapi.ModuleNameSegment,
				moduleapi.SnapshotKey{SegmentID: 1},
				moduleapi.SnapshotOpUpsert,
				&streamingpb.VChannelMeta{},
			),
		},
	}

	saveCalls := 0
	saveMock := mockey.Mock((*recoveryStorageImpl).saveRecoverySnapshot).To(func(
		*recoveryStorageImpl,
		context.Context,
		*metastore.WALRecoverySnapshot,
	) error {
		saveCalls++
		return nil
	}).Build()
	defer saveMock.UnPatch()

	err := storage.persistDirtySnapshot(context.Background(), mlog.DebugLevel)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "payload is not SegmentAssignmentMeta")
	assert.Zero(t, saveCalls)
}

func TestRetryOperationWithBackoffStopsOnNonRetryableError(t *testing.T) {
	for _, expected := range []error{merr.WrapErrServiceInternalMsg("invalid recovery snapshot"), metastore.ErrRecoveryWriterFenced} {
		attempts := 0
		err := retryOperationWithBackoff(t.Context(), mlog.With(), func(context.Context) error {
			attempts++
			return expected
		})
		require.ErrorIs(t, err, expected)
		assert.Equal(t, 1, attempts)
	}
}

func newOrderedDirtySnapshot(
	moduleName moduleapi.ModuleName,
	key moduleapi.SnapshotKey,
	op moduleapi.SnapshotOp,
	payload proto.Message,
) *orderedDirtySnapshot {
	return &orderedDirtySnapshot{
		moduleName: moduleName,
		key:        key,
		op:         op,
		payload:    payload,
	}
}

type orderedDirtySnapshot struct {
	moduleName    moduleapi.ModuleName
	key           moduleapi.SnapshotKey
	op            moduleapi.SnapshotOp
	payload       proto.Message
	markPersisted func()
}

func (s *orderedDirtySnapshot) ModuleName() moduleapi.ModuleName {
	return s.moduleName
}

func (s *orderedDirtySnapshot) Key() moduleapi.SnapshotKey {
	return s.key
}

func (s *orderedDirtySnapshot) Op() moduleapi.SnapshotOp {
	return s.op
}

func (s *orderedDirtySnapshot) Payload() proto.Message {
	return s.payload
}

func (s *orderedDirtySnapshot) MarkPersisted() {
	s.markPersisted()
}

func assertCheckpointPointEqual(t *testing.T, expected, actual *WALCheckpoint) {
	t.Helper()
	require.NotNil(t, expected)
	require.NotNil(t, actual)
	assert.Equal(t, expected.TimeTick, actual.TimeTick)
	assert.True(t, expected.MessageID.EQ(actual.MessageID))
}

func newAckTestRecoveryBarrier(t *testing.T, timetick uint64, lastConfirmed int64) message.ImmutableMessage {
	t.Helper()
	return message.NewRecoveryBarrierMessageBuilderV2().WithAllVChannel().
		WithHeader(&message.RecoveryBarrierMessageHeader{}).
		WithBody(&message.RecoveryBarrierMessageBody{}).
		MustBuildMutable().WithTimeTick(timetick).
		WithLastConfirmed(walimplstest.NewTestMessageID(lastConfirmed)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(lastConfirmed + 1))
}

func newAckTestTimeTickMessage(t *testing.T, timetick uint64, lastConfirmed int64) message.ImmutableMessage {
	t.Helper()
	mutable, err := message.NewTimeTickMessageBuilderV1().
		WithHeader(&message.TimeTickMessageHeader{}).
		WithVChannel("test-vchannel").
		WithBody(&msgpb.TimeTickMsg{}).
		BuildMutable()
	require.NoError(t, err)
	return mutable.
		WithTimeTick(timetick).
		WithLastConfirmed(walimplstest.NewTestMessageID(lastConfirmed)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(lastConfirmed + 1))
}

func TestPersistReportsCapturedFullAndBaseMaterializationFrontiers(t *testing.T) {
	checkpoint := &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10}
	storage := newTestRecoveryStorage(t, checkpoint)
	t.Cleanup(storage.metrics.Close)
	storage.SetLogger(mlog.With())
	storage.summaryManager = walsummary.NewManager(walsummary.ManagerConfig{})
	storage.pendingPersistSnapshot = &dirtyPersistSnapshot{Checkpoint: checkpoint, ModuleDirtySnaps: []moduleapi.DirtySnapshot{
		newOrderedDirtySnapshot(moduleapi.ModuleNameVChannel, moduleapi.SnapshotKey{VChannel: "full"}, moduleapi.SnapshotOpUpsert, &streamingpb.VChannelMeta{Vchannel: "full", TransformMaterializedTimeTick: 100}),
		newOrderedDirtySnapshot(moduleapi.ModuleNameVChannel, moduleapi.SnapshotKey{VChannel: "base"}, moduleapi.SnapshotOpUpsertBase, &streamingpb.VChannelMeta{Vchannel: "base", TransformMaterializedTimeTick: 200}),
	}}
	for _, snap := range storage.pendingPersistSnapshot.ModuleDirtySnaps {
		snap.(*orderedDirtySnapshot).markPersisted = func() {}
	}
	attempts := 0
	save := mockey.Mock((*recoveryStorageImpl).saveRecoverySnapshot).To(func(_ *recoveryStorageImpl, _ context.Context, snapshot *metastore.WALRecoverySnapshot) error {
		attempts++
		require.Equal(t, uint64(100), snapshot.VChannels["full"].GetTransformMaterializedTimeTick())
		require.Equal(t, uint64(200), snapshot.VChannelBaseMetas["base"].GetTransformMaterializedTimeTick())
		if attempts == 1 {
			return context.DeadlineExceeded
		}
		return nil
	}).Build()
	defer save.UnPatch()
	releases := map[string]uint64{}
	advance := mockey.Mock((*walsummary.Manager).AdvanceGCTimeTick).To(func(_ *walsummary.Manager, vc string, tt uint64) { releases[vc] = tt }).Build()
	defer advance.UnPatch()
	require.Error(t, storage.persistDirtySnapshot(context.Background(), mlog.DebugLevel))
	require.Empty(t, releases, "failed persistence cannot release Summary history")
	require.NoError(t, storage.persistDirtySnapshot(context.Background(), mlog.DebugLevel))
	require.Equal(t, map[string]uint64{"full": 100, "base": 200}, releases)
}

func TestSummaryCoveragePrecedesVChannelObservation(t *testing.T) {
	checkpoint := &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10}
	storage := newTestRecoveryStorage(t, checkpoint)
	t.Cleanup(storage.metrics.Close)
	storage.summaryManager = walsummary.NewManager(walsummary.ManagerConfig{})
	observed := false
	patch := mockey.Mock((*vchannel.PChannelRecoveryManager).ObserveMessage).To(func(_ *vchannel.PChannelRecoveryManager, ctx context.Context, retained message.RetainedImmutableMessage) error {
		batch, err := storage.summaryManager.ReadTransform(ctx, "v1", 0, retained.Message().TimeTick(), walsummary.ReadLimits{MaxRows: 1})
		require.NoError(t, err)
		require.Equal(t, retained.Message().TimeTick(), batch.CoveredThrough, "a VChannel task must already see complete Summary coverage")
		require.Len(t, batch.Entries, 1)
		observed = true

		return nil
	}).Build()
	defer patch.UnPatch()
	storage.observeMessage(context.Background(), newRecoveryTestDeleteMessage(t, "v1", 20))
	require.True(t, observed)
}

func TestFlushAllCheckpointWaitsForEveryL0AndCapturesMaterializedMeta(t *testing.T) {
	ctx := context.Background()
	initial := &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10}
	storage := newTestRecoveryStorage(t, initial)
	t.Cleanup(storage.metrics.Close)
	var tasks []nodescheduler.Task
	submit := mockey.Mock(mockey.GetMethod(storage.taskScheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
		tasks = append(tasks, task)
		return nil
	}).Build()
	defer submit.UnPatch()
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
		PChannel: storage.channel.Name,
		VChannelMetas: map[string]*streamingpb.VChannelMeta{
			"v1": {Vchannel: "v1", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, TransformMaterializedTimeTick: 10},
			"v2": {Vchannel: "v2", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, TransformMaterializedTimeTick: 10},
		},
		SummaryManager: summary, Runtime: moduleapi.Runtime{Scheduler: storage.taskScheduler, Notifier: storage},
	})
	require.NoError(t, err)
	defer manager.Close()
	storage.vchannelManager = manager
	storage.summaryManager = summary
	raw := message.NewFlushAllMessageBuilderV2().WithVChannel("").
		WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).MustBuildMutable().
		WithTimeTick(20).WithLastConfirmed(walimplstest.NewTestMessageID(2)).IntoImmutableMessage(walimplstest.NewTestMessageID(3))
	storage.observeMessage(ctx, raw)
	storage.observeMessage(ctx, newAckTestTimeTickMessage(t, 30, 4))
	require.Len(t, tasks, 2)
	require.Equal(t, uint64(10), storage.ackTracker.CompletedPoint().TimeTick)
	require.NoError(t, tasks[0].Execute(ctx))
	require.Equal(t, uint64(10), storage.ackTracker.CompletedPoint().TimeTick, "one VChannel cannot release the shared request")
	require.NoError(t, tasks[1].Execute(ctx))
	require.Equal(t, uint64(30), storage.ackTracker.CompletedPoint().TimeTick)
	batch := storage.consumeDirtySnapshot()
	require.NotNil(t, batch)
	require.Equal(t, uint64(30), batch.Checkpoint.TimeTick)
	snapshot, err := storage.buildRecoverySnapshot(batch)
	require.NoError(t, err)
	require.Len(t, snapshot.VChannelBaseMetas, 2)
	for _, meta := range snapshot.VChannelBaseMetas {
		require.Equal(t, uint64(20), meta.GetTransformMaterializedTimeTick(), "dirty M must accompany a checkpoint past Flush")
	}
}

func TestBroadcastFlushWaitsForL0AndCloseDoesNotCompleteIt(t *testing.T) {
	for _, closeBeforeOutput := range []bool{false, true} {
		t.Run(map[bool]string{false: "complete", true: "close"}[closeBeforeOutput], func(t *testing.T) {
			ctx := context.Background()
			storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10})
			tasks := make(chan nodescheduler.Task, 4)
			submit := mockey.Mock(mockey.GetMethod(storage.taskScheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
				tasks <- task
				return nil
			}).Build()
			defer submit.UnPatch()
			defer storage.closeRecoveryResources()
			summary := walsummary.NewManager(walsummary.ManagerConfig{})
			manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
				PChannel:       storage.channel.Name,
				VChannelMetas:  map[string]*streamingpb.VChannelMeta{"v1": {Vchannel: "v1", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, TransformMaterializedTimeTick: 10}},
				SummaryManager: summary, Runtime: moduleapi.Runtime{Scheduler: storage.taskScheduler, Notifier: storage},
			})
			require.NoError(t, err)
			storage.vchannelManager = manager
			storage.summaryManager = summary
			acked := make(chan struct{})
			storage.broadcastAck.ack = func(context.Context, message.ImmutableMessage, *anypb.Any) error { close(acked); return nil }
			raw := newBroadcastAckMessageWith(t, message.NewManualFlushMessageBuilderV2().WithBroadcast([]string{"v1"}).
				WithHeader(&message.ManualFlushMessageHeader{}).WithBody(&message.ManualFlushMessageBody{}), 1, 20)
			storage.observeMessage(ctx, raw)
			require.Len(t, tasks, 1, "only L0 work is ready before its retained handle releases")
			l0Task := <-tasks
			require.False(t, storage.broadcastAck.allList.front.exclusive.Load())
			require.Equal(t, uint64(10), storage.ackTracker.CompletedPoint().TimeTick)
			if closeBeforeOutput {
				storage.closeRecoveryResources()
				select {
				case <-acked:
					t.Fatal("unfinished L0 work was acknowledged")
				default:
				}
				require.Equal(t, uint64(10), storage.ackTracker.CompletedPoint().TimeTick)
				require.False(t, storage.broadcastAck.allList.front.exclusive.Load(), "close cannot release the pending L0 handle as success")
				return
			}
			require.NoError(t, l0Task.Execute(ctx))
			select {
			case <-acked:
			case <-time.After(time.Second):
				t.Fatal("L0 completion did not wake BroadcastAck")
			}
			require.Eventually(t, func() bool { return storage.ackTracker.CompletedPoint().TimeTick == 20 }, time.Second, time.Millisecond)

			require.Equal(t, uint64(20), storage.ackTracker.CompletedPoint().TimeTick)
		})
	}
}

func TestBroadcastFlushAllWaitsForEveryVChannel(t *testing.T) {
	ctx := context.Background()
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10})
	tasks := make(chan nodescheduler.Task, 4)
	submit := mockey.Mock(mockey.GetMethod(storage.taskScheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
		tasks <- task
		return nil
	}).Build()
	defer submit.UnPatch()
	defer storage.closeRecoveryResources()
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
		PChannel: storage.channel.Name,
		VChannelMetas: map[string]*streamingpb.VChannelMeta{
			"v1": {Vchannel: "v1", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, TransformMaterializedTimeTick: 10},
			"v2": {Vchannel: "v2", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, TransformMaterializedTimeTick: 10},
		},
		SummaryManager: summary, Runtime: moduleapi.Runtime{Scheduler: storage.taskScheduler, Notifier: storage},
	})
	require.NoError(t, err)
	storage.vchannelManager = manager
	storage.summaryManager = summary
	acked := make(chan struct{})
	storage.broadcastAck.ack = func(context.Context, message.ImmutableMessage, *anypb.Any) error {
		close(acked)
		return nil
	}
	raw := newBroadcastAckMessageWith(t, message.NewFlushAllMessageBuilderV2().
		WithClusterLevelBroadcast(message.ClusterChannels{
			Channels: []string{storage.channel.Name}, ControlChannel: funcutil.GetControlChannel(storage.channel.Name),
		}, message.OptBuildBroadcastAckMode(message.BroadcastAckModeSyncUp)).
		WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}), 1, 20)
	storage.observeMessage(ctx, raw)
	require.Len(t, tasks, 2, "the control-channel copy must flush every VChannel on its PChannel")
	first, second := <-tasks, <-tasks
	require.NoError(t, first.Execute(ctx))
	require.False(t, storage.broadcastAck.allList.front.exclusive.Load(), "one unfinished VChannel must block Ack")
	require.Empty(t, tasks)
	select {
	case <-acked:
		t.Fatal("unfinished L0 work was acknowledged")
	default:
	}
	require.NoError(t, second.Execute(ctx))
	select {
	case <-acked:
	case <-time.After(time.Second):
		t.Fatal("all VChannel completions did not wake BroadcastAck")
	}
	require.Eventually(t, func() bool { return storage.ackTracker.CompletedPoint().TimeTick == 20 }, time.Second, time.Millisecond)

	require.Equal(t, uint64(10), storage.GetCheckpoint(ctx).TimeTick, "Ack must not wait for global checkpoint publication")
	batch := storage.consumeDirtySnapshot()
	require.NotNil(t, batch)
	snapshot, err := storage.buildRecoverySnapshot(batch)
	require.NoError(t, err)
	require.Len(t, snapshot.VChannelBaseMetas, 2)
	for _, meta := range snapshot.VChannelBaseMetas {
		require.Equal(t, uint64(20), meta.GetTransformMaterializedTimeTick(), "Ack must follow dirty metadata installation")
	}
}

func TestBroadcastCreateAllSnapshotsWaitsForEveryVChannel(t *testing.T) {
	ctx := context.Background()
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10})
	tasks := make(chan nodescheduler.Task, 4)
	submit := mockey.Mock(mockey.GetMethod(storage.taskScheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
		tasks <- task
		return nil
	}).Build()
	defer submit.UnPatch()
	defer storage.closeRecoveryResources()
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	lifecycle := segment.NewSegmentLifecycleWriter(nil, 1)
	var committed []int64
	commit := mockey.Mock(mockey.GetMethod(lifecycle, "CommitL1SegmentWithTransformStart")).To(func(_ context.Context, meta *streamingpb.SegmentAssignmentMeta, _ uint64) (*viewpb.DataVersion, error) {
		committed = append(committed, meta.GetSegmentId())
		return &viewpb.DataVersion{StreamingVersion: 1}, nil
	}).Build()
	defer commit.UnPatch()
	manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
		PChannel: storage.channel.Name,
		VChannelMetas: map[string]*streamingpb.VChannelMeta{
			"v1": {Vchannel: "v1", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, TransformMaterializedTimeTick: 10},
			"v2": {Vchannel: "v2", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, TransformMaterializedTimeTick: 10},
		},
		Segments: map[int64]*streamingpb.SegmentAssignmentMeta{
			1: {SegmentId: 1, PartitionId: 1, Vchannel: "v1", State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING, CheckpointTimeTick: 10, Stat: &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 5}},
			2: {SegmentId: 2, PartitionId: 2, Vchannel: "v2", State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING, CheckpointTimeTick: 10, Stat: &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 5}},
		},
		SegmentLifecycle: lifecycle,
		SummaryManager:   summary, Runtime: moduleapi.Runtime{Scheduler: storage.taskScheduler, Notifier: storage},
	})
	require.NoError(t, err)
	storage.vchannelManager = manager
	storage.summaryManager = summary
	acked := make(chan struct{})
	storage.broadcastAck.ack = func(context.Context, message.ImmutableMessage, *anypb.Any) error {
		close(acked)
		return nil
	}
	raw := newBroadcastAckMessageWith(t, message.NewCreateAllSnapshotsMessageBuilderV2().
		WithClusterLevelBroadcast(message.ClusterChannels{
			Channels: []string{storage.channel.Name}, ControlChannel: funcutil.GetControlChannel(storage.channel.Name),
		}, message.OptBuildBroadcastAckSyncUp()).
		WithHeader(&message.CreateAllSnapshotsMessageHeader{JobId: 1}).
		WithBody(&message.CreateAllSnapshotsMessageBody{}), 1, 20)
	storage.observeMessage(ctx, raw)
	require.Len(t, tasks, 2, "only growing L1 segments need flush; idle VChannels skip L0 materializer tasks")
	for i := 0; i < 2; i++ {
		task := <-tasks
		require.NoError(t, task.Execute(ctx))
		if i < 1 {
			select {
			case <-acked:
				t.Fatal("BroadcastAck fired before all VChannel L1 work finished")
			default:
			}
		}
	}
	require.ElementsMatch(t, []int64{1, 2}, committed)
	select {
	case <-acked:
	case <-time.After(time.Second):
		t.Fatal("all VChannel completions did not wake BroadcastAck")
	}
	require.Eventually(t, func() bool { return storage.ackTracker.CompletedPoint().TimeTick == 20 }, time.Second, time.Millisecond)
	require.Equal(t, uint64(10), storage.GetCheckpoint(ctx).TimeTick, "Ack must not wait for global checkpoint publication")
	if batch := storage.consumeDirtySnapshot(); batch != nil {
		snapshot, err := storage.buildRecoverySnapshot(batch)
		require.NoError(t, err)
		require.Empty(t, snapshot.VChannelBaseMetas, "idle VChannels must not dirty VChannelMeta on CreateAllSnapshots")
	}
}

func TestCreateAllSnapshotsAckNoneGatesPersistedV2Checkpoint(t *testing.T) {
	ctx := context.Background()
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: rmq.NewRmqID(1),
		TimeTick:  10,
		Magic:     utility.RecoveryMagicRecoveryStorageV2,
	})
	tasks := make(chan nodescheduler.Task, 8)
	submit := mockey.Mock(mockey.GetMethod(storage.taskScheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
		tasks <- task
		return nil
	}).Build()
	defer submit.UnPatch()
	defer storage.closeRecoveryResources()

	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	summaryAck := mockey.Mock((*walsummary.Manager).LastAcked).Return(uint64(30)).Build()
	defer summaryAck.UnPatch()

	lifecycle := segment.NewSegmentLifecycleWriter(nil, 1)
	var committed []int64
	commit := mockey.Mock(mockey.GetMethod(lifecycle, "CommitL1SegmentWithTransformStart")).To(func(_ context.Context, meta *streamingpb.SegmentAssignmentMeta, _ uint64) (*viewpb.DataVersion, error) {
		committed = append(committed, meta.GetSegmentId())
		return &viewpb.DataVersion{StreamingVersion: 1}, nil
	}).Build()
	defer commit.UnPatch()

	l0Mat := mockey.Mock((*l0materializer.SyncMaterializer).Materialize).Return(nil).Build()
	defer l0Mat.UnPatch()

	manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
		PChannel: storage.channel.Name,
		VChannelMetas: map[string]*streamingpb.VChannelMeta{
			"v1": {Vchannel: "v1", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, TransformMaterializedTimeTick: 10},
			"v2": {Vchannel: "v2", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, TransformMaterializedTimeTick: 10},
		},
		Segments: map[int64]*streamingpb.SegmentAssignmentMeta{
			1: {SegmentId: 1, PartitionId: 1, Vchannel: "v1", State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING, CheckpointTimeTick: 10, Stat: &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 5}},
		},
		SegmentLifecycle:   lifecycle,
		L0Materializer:     &l0materializer.SyncMaterializer{},
		L0MaterializeBytes: 1 << 20, // keep delete buffered until CreateAllSnapshots barrier
		SummaryManager:     summary,
		Runtime:            moduleapi.Runtime{Scheduler: storage.taskScheduler, Notifier: storage},
	})
	require.NoError(t, err)
	storage.vchannelManager = manager
	storage.summaryManager = summary
	storage.broadcastAck.ack = func(context.Context, message.ImmutableMessage, *anypb.Any) error { return nil }

	var savedCP *streamingpb.WALCheckpoint
	save := mockey.Mock((*recoveryStorageImpl).saveRecoverySnapshot).To(func(_ *recoveryStorageImpl, _ context.Context, snap *metastore.WALRecoverySnapshot) error {
		if snap.ConsumeCheckpoint != nil {
			savedCP = proto.Clone(snap.ConsumeCheckpoint).(*streamingpb.WALCheckpoint)
		}
		return nil
	}).Build()
	defer save.UnPatch()

	// Buffer an L0 delete on v2 at timetick 15 (stays pending until CreateAllSnapshots).
	rawDel := message.MustAsImmutableDeleteMessageV1(newRecoveryTestDeleteMessage(t, "v2", 15))
	delMsg := message.NewDeleteMessageBuilderV1().WithVChannel("v2").WithHeader(rawDel.Header()).WithBody(rawDel.MustBody()).
		MustBuildMutable().WithTimeTick(15).WithLastConfirmed(rmq.NewRmqID(14)).IntoImmutableMessage(rmq.NewRmqID(15))
	storage.observeMessage(ctx, delMsg)

	// Production CreateAllSnapshots message uses BroadcastAckModeNone at timetick 20.
	rawFence := message.NewCreateAllSnapshotsMessageBuilderV2().
		WithUnreplicable().
		WithClusterLevelBroadcast(message.ClusterChannels{
			Channels: []string{storage.channel.Name}, ControlChannel: funcutil.GetControlChannel(storage.channel.Name),
		}, message.OptBuildBroadcastAckMode(message.BroadcastAckModeNone)).
		WithHeader(&message.CreateAllSnapshotsMessageHeader{JobId: 1}).
		WithBody(&message.CreateAllSnapshotsMessageBody{}).
		MustBuildBroadcast().
		WithBroadcastID(1).
		SplitIntoMutableMessage()[0].
		WithTimeTick(20).
		WithLastConfirmed(rmq.NewRmqID(19)).
		IntoImmutableMessage(rmq.NewRmqID(20))
	storage.observeMessage(ctx, rawFence)

	tick := message.NewTimeTickMessageBuilderV1().WithAllVChannel().
		WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).
		MustBuildMutable().WithTimeTick(30).WithLastConfirmed(rmq.NewRmqID(29)).IntoImmutableMessage(rmq.NewRmqID(30))
	storage.observeMessage(ctx, tick)

	// Expect exactly 2 tasks: L1 flush on v1 + L0 materializer on v2 (idle L0 on v1 skipped).
	require.Len(t, tasks, 2, "must enqueue L1 flush for v1 and L0 flush for v2 only")

	// Before either task finishes, persisted V2 checkpoint must remain below fence (20).
	require.NoError(t, storage.persistDirtySnapshot(ctx, mlog.DebugLevel))
	require.Less(t, storage.GetCheckpoint(ctx).TimeTick, uint64(20))

	// Completing only 1 of 2 tasks must still keep persisted V2 checkpoint below fence (20).
	firstTask := <-tasks
	require.NoError(t, firstTask.Execute(ctx))
	require.NoError(t, storage.persistDirtySnapshot(ctx, mlog.DebugLevel))
	require.Less(t, storage.GetCheckpoint(ctx).TimeTick, uint64(20), "checkpoint must not cross fence while either L1 or L0 is unfinished")

	// Completing the second task and persisting advances V2 WALCheckpoint past fence (20).
	secondTask := <-tasks
	require.NoError(t, secondTask.Execute(ctx))
	require.Equal(t, []int64{1}, committed)
	require.Eventually(t, func() bool { return storage.ackTracker.CompletedPoint().TimeTick >= 20 }, time.Second, time.Millisecond)
	require.NoError(t, storage.persistDirtySnapshot(ctx, mlog.DebugLevel))
	require.NotNil(t, savedCP)
	require.GreaterOrEqual(t, savedCP.GetTimeTick(), uint64(20))
	require.EqualValues(t, utility.RecoveryMagicRecoveryStorageV2, savedCP.GetRecoveryMagic())
	require.GreaterOrEqual(t, storage.GetCheckpoint(ctx).TimeTick, uint64(20))
	require.EqualValues(t, utility.RecoveryMagicRecoveryStorageV2, storage.GetCheckpoint(ctx).Magic)
}

func TestDurableSummaryAllowsCheckpointBeforeL0(t *testing.T) {
	ctx := context.Background()
	initial := &utility.WALCheckpoint{MessageID: rmq.NewRmqID(1), TimeTick: 10}
	storage := newTestRecoveryStorage(t, initial)
	t.Cleanup(storage.metrics.Close)
	var tasks []nodescheduler.Task
	submit := mockey.Mock(mockey.GetMethod(storage.taskScheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
		tasks = append(tasks, task)
		return nil
	}).Build()
	defer submit.UnPatch()
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	ack := mockey.Mock((*walsummary.Manager).LastAcked).Return(uint64(30)).Build()
	defer ack.UnPatch()
	outputErr := context.DeadlineExceeded
	write := mockey.Mock((*l0materializer.SyncMaterializer).Materialize).To(func(_ *l0materializer.SyncMaterializer, _ context.Context, _ l0materializer.MaterializeRequest) error {
		return outputErr
	}).Build()
	defer write.UnPatch()
	manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
		PChannel: storage.channel.Name, VChannelMetas: map[string]*streamingpb.VChannelMeta{"v1": {Vchannel: "v1", TransformMaterializedTimeTick: 10}},
		Runtime: moduleapi.Runtime{Scheduler: storage.taskScheduler, Notifier: storage}, SummaryManager: summary, L0Materializer: &l0materializer.SyncMaterializer{}, L0MaterializeBytes: 1,
	})
	require.NoError(t, err)
	defer manager.Close()
	storage.vchannelManager = manager
	storage.summaryManager = summary
	raw := message.MustAsImmutableDeleteMessageV1(newRecoveryTestDeleteMessage(t, "v1", 20))
	deleted := message.NewDeleteMessageBuilderV1().WithVChannel("v1").WithHeader(raw.Header()).WithBody(raw.MustBody()).MustBuildMutable().WithTimeTick(20).WithLastConfirmed(rmq.NewRmqID(20)).IntoImmutableMessage(rmq.NewRmqID(21))
	storage.observeMessage(ctx, deleted)
	tick := message.NewTimeTickMessageBuilderV1().WithAllVChannel().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).MustBuildMutable().WithTimeTick(30).WithLastConfirmed(rmq.NewRmqID(31)).IntoImmutableMessage(rmq.NewRmqID(32))
	storage.observeMessage(ctx, tick)
	require.Len(t, tasks, 1)
	require.Error(t, tasks[0].Execute(ctx))
	require.EqualValues(t, 30, storage.ackTracker.CompletedPoint().TimeTick)
	require.EqualValues(t, 30, storage.consumeDirtySnapshot().Checkpoint.TimeTick)
	outputErr = nil
	require.NoError(t, tasks[0].Execute(ctx))
	batch := storage.consumeDirtySnapshot()
	require.NotNil(t, batch)
	require.Equal(t, uint64(30), batch.Checkpoint.TimeTick, "payload-free progress can exceed M")
	snapshot, err := storage.buildRecoverySnapshot(batch)
	require.NoError(t, err)
	require.Equal(t, uint64(20), snapshot.VChannelBaseMetas["v1"].GetTransformMaterializedTimeTick())
	require.Equal(t, uint64(10), storage.GetCheckpoint(ctx).TimeTick, "candidate is not yet published")
}

func TestPersistenceFailureNotifiesWALOwner(t *testing.T) {
	for _, name := range []string{"terminal_error", "close", "writer_fenced"} {
		canceled := name == "close"
		t.Run(name, func(t *testing.T) {
			checkpoint := &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10}
			storage := newTestRecoveryStorage(t, checkpoint)
			t.Cleanup(storage.metrics.Close)
			storage.SetLogger(mlog.With())
			reported := make(chan error, 1)
			WithRecoveryFatalHandler(func(err error) { reported <- err })(storage)
			next := checkpoint.Clone()
			next.TimeTick = 20
			snapshot := &dirtyPersistSnapshot{Checkpoint: next, CheckpointDirty: true}
			storage.pendingPersistSnapshot = snapshot
			failure := merr.WrapErrServiceInternalMsg("invalid snapshot")
			if name == "writer_fenced" {
				failure = metastore.ErrRecoveryWriterFenced
			}
			patch := mockey.Mock((*recoveryStorageImpl).saveRecoverySnapshot).To(func(_ *recoveryStorageImpl, ctx context.Context, _ *metastore.WALRecoverySnapshot) error {
				if canceled {
					storage.backgroundTaskNotifier.Cancel()
					return ctx.Err()
				}
				return failure
			}).Build()
			defer patch.UnPatch()
			storage.persistNotifier <- struct{}{}
			done := make(chan struct{})
			go func() { storage.backgroundTask(); close(done) }()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				storage.backgroundTaskNotifier.Cancel()
				t.Fatal("persistence did not stop")
			}
			if canceled || name == "writer_fenced" {
				require.Empty(t, reported)
			} else {
				require.Len(t, reported, 1)
				require.ErrorIs(t, <-reported, failure)
			}
			require.Same(t, snapshot, storage.pendingPersistSnapshot, "failure preserves the frozen batch")
			require.Equal(t, uint64(10), storage.checkpoint.TimeTick, "failed publication cannot advance checkpoint")
			require.Zero(t, testutil.ToFloat64(storage.metrics.isOnPersisting))
		})
	}
}

func TestSummaryFailureNotifiesWALOwner(t *testing.T) {
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	resource.InitForTest(t, resource.OptChunkManager(cm))
	for _, closing := range []bool{false, true} {
		name := "terminal_error"
		if closing {
			name = "close"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			checkpoint := &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10}
			recovery := newTestRecoveryStorage(t, checkpoint)
			t.Cleanup(recovery.metrics.Close)
			t.Cleanup(recovery.taskScheduler.Close)
			t.Cleanup(recovery.backgroundTaskNotifier.Cancel)
			reported := make(chan error, 1)
			WithRecoveryFatalHandler(func(err error) { reported <- err })(recovery)
			var err error
			recovery.summaryManager, err = recovery.newSummaryManager(moduleapi.Runtime{Scheduler: immediateTaskScheduler{}})
			require.NoError(t, err)
			recovery.summaryManager.InitLastAcked(10)
			patch := mockey.Mock((*storage.LocalChunkManager).Write).Return(walsummary.ErrStoreCorrupted).Build()
			defer patch.UnPatch()
			if closing {
				recovery.backgroundTaskNotifier.Cancel()
			}
			recovery.summaryManager.ObserveMessage(ctx, newRecoveryTestDeleteMessage(t, "v1", 20))
			recovery.summaryManager.RequestFlushThrough(20)
			if closing {
				require.Empty(t, reported)
			} else {
				require.Len(t, reported, 1)
				require.ErrorIs(t, <-reported, walsummary.ErrStoreCorrupted)
			}
			require.Equal(t, uint64(10), recovery.summaryManager.LastAcked())
			require.Equal(t, uint64(10), recovery.GetCheckpoint(ctx).TimeTick)
		})
	}
}

func TestObservedBroadcastBarrierScopes(t *testing.T) {
	for _, tc := range []struct {
		name, channel                    string
		global, blocksFirst, blocksOther bool
	}{
		{"shard", "p_1v0", false, true, false},
		{"control", funcutil.GetControlChannel("p"), false, false, false},
		{"physical", funcutil.GetControlChannel("p"), true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10})
			t.Cleanup(storage.metrics.Close)
			t.Cleanup(storage.broadcastAck.Close)
			module := &retainingRecoveryModule{}
			installRetainingManager(t, storage, module)
			storage.broadcastAck.ack = func(context.Context, message.ImmutableMessage, *anypb.Any) error { return nil }
			var msg message.ImmutableMessage
			if tc.global {
				msg = newBroadcastAckMessageWith(t, message.NewFlushAllMessageBuilderV2().
					WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).
					WithClusterLevelBroadcast(message.ClusterChannels{Channels: []string{"p"}, ControlChannel: tc.channel}, message.OptBuildBroadcastAckBarrier()), 1, 20)
			} else {
				msg = ackLaneMessage(t, tc.channel, 20, message.OptBuildBroadcastAckBarrier())
			}
			require.NoError(t, storage.observeMessage(t.Context(), msg))
			b := storage.flushBarrier
			require.True(t, b.Allows("p_1v0", 20))
			require.Equal(t, !tc.blocksFirst, b.Allows("p_1v0", 21))
			require.Equal(t, !tc.blocksOther, b.Allows("p_2v0", 21))
			module.handle.Release()
			require.Eventually(t, func() bool { return storage.ackTracker.CompletedPoint().TimeTick == 20 }, time.Second, time.Millisecond)
			require.True(t, b.Allows("p_1v0", 21))
			require.True(t, b.Allows("p_2v0", 21))
		})
	}
}

func TestReplicaObservationIncludesIdleConfirmations(t *testing.T) {
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10})
	t.Cleanup(storage.metrics.Close)
	require.NoError(t, storage.observeMessage(t.Context(), newAckTestTimeTickMessage(t, 20, 2)))
	require.EqualValues(t, 20, storage.vchannelManager.ObservedTimeTick())
}

func TestL0BacklogFailureNotifiesWALOwner(t *testing.T) {
	resource.InitForTest(t, resource.OptChunkManager(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))))
	defer resource.Resource().TimeTickInspector().Close()
	for _, mode := range []string{"migration", "closing", "startup failure"} {
		t.Run(mode, func(t *testing.T) {
			env := snpkindex.NewFakeEnv(t, t.TempDir())
			resource.OptPKIndexManager(env.Manager)(resource.Resource())
			defer resource.OptPKIndexManager(nil)(resource.Resource())
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			scheduler := nodescheduler.New(1)
			defer scheduler.Close()
			reported := make(chan error, 2)
			rs := newRecoveryStorage(types.PChannelInfo{Name: "test-pchannel"}, &utility.WALCheckpoint{
				MessageID: walimplstest.NewTestMessageID(1), TimeTick: 200, Magic: utility.RecoveryMagicStreamingInitialized,
			}, WithNodeScheduler(scheduler), WithWriterCatalog(testRecoveryWriter{}), WithRecoveryFatalHandler(func(err error) { reported <- err }))
			read := mockey.Mock((*walsummary.Manager).ReadTransform).Return(walsummary.TransformBatch{}, walsummary.ErrStoreCorrupted).Build()
			defer read.UnPatch()
			defer rs.closeRecoveryResources()
			defer rs.backgroundTaskNotifier.Cancel()
			summary := walsummary.NewManager(walsummary.ManagerConfig{})
			if mode == "startup failure" {
				env.Manager.Close()
			}
			err := rs.initRecoveryModules(ctx, map[string]*streamingpb.VChannelMeta{"v1": legacySchemaMigrationVChannel()}, nil, summary)
			if mode == "startup failure" {
				// Synchronous initialization failures must not signal an asynchronous L0 failure.
				require.ErrorContains(t, err, "recover the primary key index")
				require.Empty(t, reported)
				require.Empty(t, rs.firstCheckpoint)
				return
			}
			require.NoError(t, err)
			_, exists := rs.pkindex.Manager().VChannelState("v1")
			require.True(t, exists)
			_, exists = rs.pkindex.Manager().VChannelState("missing")
			require.False(t, exists)
			require.NoError(t, rs.observeMessage(ctx, newRecoveryTestDeleteMessage(t, "v1", 300)))
			require.Zero(t, rs.ackTracker.Pending())
			if mode == "closing" {
				rs.backgroundTaskNotifier.Cancel()
			}
			rs.vchannelManager.RequestL0BacklogThrough("v1", 300)
			require.NoError(t, rs.taskScheduler.WaitIdle(ctx))
			require.Equal(t, 1, read.Times())
			if mode == "closing" {
				require.Empty(t, reported)
				require.Empty(t, rs.firstCheckpoint)
				return
			}
			require.Len(t, reported, 1)
			err = <-reported
			require.ErrorContains(t, err, "L0 materialization stopped")
			require.ErrorIs(t, err, walsummary.ErrStoreCorrupted)
			require.Len(t, rs.firstCheckpoint, 1)
			require.ErrorIs(t, <-rs.firstCheckpoint, walsummary.ErrStoreCorrupted)
		})
	}
}
