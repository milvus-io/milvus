package recovery

import (
	"context"
	"math"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	wplog "github.com/zilliztech/woodpecker/woodpecker/log"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	messageadaptor "github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/wp"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

type recordingRecoveryStreamBuilder struct {
	param  BuildRecoveryStreamParam
	stream RecoveryStream
}

// Some tests install the catalog fault injector after constructing the storage.
type testRecoveryWriter struct{ metastore.StreamingNodeCataLog }

func (testRecoveryWriter) SaveRecoverySnapshot(ctx context.Context, channel string, snapshot *metastore.WALRecoverySnapshot) error {
	return resource.Resource().StreamingNodeCatalog().SaveRecoverySnapshot(ctx, channel, snapshot)
}

func newTestRecoveryStorage(t *testing.T, checkpoint *utility.WALCheckpoint) *recoveryStorageImpl {
	t.Helper()
	nodeScheduler := nodescheduler.New(4)
	t.Cleanup(nodeScheduler.Close)
	storage := newRecoveryStorage(
		types.PChannelInfo{Name: "test-pchannel"},
		checkpoint,
		WithNodeScheduler(nodeScheduler), WithWriterCatalog(testRecoveryWriter{}),
	)
	manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
		PChannel: "test-pchannel",
		Runtime: moduleapi.Runtime{
			Scheduler: storage.taskScheduler,
			Notifier:  storage,
		},
	})
	require.NoError(t, err)
	storage.vchannelManager = manager
	storage.installCheckpoint(storage.checkpoint)
	t.Cleanup(manager.Close)
	return storage
}

func TestConsumeDirtySnapshotUsesLastPersistedPhysicalCheckpointsForCleanup(t *testing.T) {
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(10),
		TimeTick:  10,
		Magic:     utility.RecoveryMagicRecoveryStorageV2,
	})
	var cleanup moduleapi.CleanupContext
	mock := mockey.Mock((*vchannel.PChannelRecoveryManager).ConsumeCleanupSnapshots).To(func(
		_ *vchannel.PChannelRecoveryManager,
		current moduleapi.CleanupContext,
	) []moduleapi.DirtySnapshot {
		cleanup = current
		return nil
	}).Build()
	defer mock.UnPatch()

	assert.Nil(t, storage.consumeDirtySnapshot())
	assert.Equal(t, uint64(10), cleanup.PhysicalTimeTick)
}

func TestConsumeDirtySnapshotRewritesCheckpointOnControlChange(t *testing.T) {
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(10),
		TimeTick:  10,
		Magic:     utility.RecoveryMagicRecoveryStorageV2,
	})
	// The checkpoint position is already published; only the in-memory control
	// state changes. The control fields advance atomically with the checkpoint,
	// so a control-only change must rewrite the checkpoint.
	storage.mu.Lock()
	storage.checkpoint = &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(10),
		TimeTick:  10,
		Magic:     utility.RecoveryMagicRecoveryStorageV2,
	}
	storage.pchannelControl.ReplicateCheckpoint = &commonpb.ReplicateCheckpoint{ClusterId: "source"}
	storage.mu.Unlock()

	snapshot := storage.consumeDirtySnapshot()
	require.NotNil(t, snapshot)
	require.True(t, snapshot.CheckpointDirty)
	require.NotNil(t, snapshot.Checkpoint.ReplicateCheckpoint)
	require.Equal(t, "source", snapshot.Checkpoint.ReplicateCheckpoint.GetClusterId())

	// Consuming again without any further change is a no-op: the position and
	// the control state both match the last frozen checkpoint.
	storage.mu.Lock()
	storage.checkpoint = snapshot.Checkpoint.Clone()
	storage.mu.Unlock()
	assert.Nil(t, storage.consumeDirtySnapshot())
}

func TestConsumeCheckpointEqualComparesControlFields(t *testing.T) {
	base := &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(10),
		TimeTick:  10,
		Magic:     utility.RecoveryMagicRecoveryStorageV2,
	}
	assert.True(t, consumeCheckpointEqual(base, base.Clone()))

	withCP := &utility.WALCheckpoint{
		MessageID:           walimplstest.NewTestMessageID(10),
		TimeTick:            10,
		ReplicateCheckpoint: &commonpb.ReplicateCheckpoint{ClusterId: "cluster-a"},
	}
	withOtherCP := withCP.Clone()
	withOtherCP.ReplicateCheckpoint = &commonpb.ReplicateCheckpoint{ClusterId: "cluster-b"}
	assert.False(t, consumeCheckpointEqual(withCP, withOtherCP))

	withConfig := &utility.WALCheckpoint{
		MessageID:       walimplstest.NewTestMessageID(10),
		TimeTick:        10,
		ReplicateConfig: &commonpb.ReplicateConfiguration{},
	}
	assert.False(t, consumeCheckpointEqual(base, withConfig))
}

func TestRecoveryStorageCloseDoesNotPersist(t *testing.T) {
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(10),
		TimeTick:  10,
	})
	storage.cfg.persistInterval = time.Hour
	storage.mu.Lock()
	storage.dirtyCounter++
	storage.mu.Unlock()
	persisted := 0
	persistMock := mockey.Mock((*recoveryStorageImpl).persistDirtySnapshot).To(func(
		_ *recoveryStorageImpl,
		_ context.Context,
		_ mlog.Level,
	) error {
		persisted++
		return nil
	}).Build()
	defer persistMock.UnPatch()

	go storage.backgroundTask()
	storage.startAckTracker()
	storage.Close()

	assert.Zero(t, persisted)
}

func TestGetCheckpointReturnsPublishedPoint(t *testing.T) {
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(10),
		TimeTick:  10,
		Magic:     utility.RecoveryMagicRecoveryStorageV2,
	})
	msg := newAckTestTimeTickMessage(t, 20, 20)
	owner := storage.ackTracker.Track(msg)
	owner.Release()
	require.Equal(t, uint64(20), storage.ackTracker.CompletedPoint().TimeTick)

	checkpoint := storage.GetCheckpoint(context.Background())
	require.NotNil(t, checkpoint)
	assert.Equal(t, uint64(10), checkpoint.TimeTick)
	assert.True(t, walimplstest.NewTestMessageID(10).EQ(checkpoint.MessageID))
}

func (b *recordingRecoveryStreamBuilder) WALName() message.WALName {
	return message.WALNameTest
}

func (b *recordingRecoveryStreamBuilder) Channel() types.PChannelInfo {
	return types.PChannelInfo{Name: "test-pchannel"}
}

func (b *recordingRecoveryStreamBuilder) Build(param BuildRecoveryStreamParam) RecoveryStream {
	b.param = param
	if b.stream != nil {
		return b.stream
	}
	return &closedRecoveryStream{ch: make(chan message.ImmutableMessage)}
}

func (b *recordingRecoveryStreamBuilder) RWWALImpls() walimpls.WALImpls {
	return nil
}

type closedRecoveryStream struct {
	ch chan message.ImmutableMessage
}

func (s *closedRecoveryStream) Chan() <-chan message.ImmutableMessage {
	close(s.ch)
	return s.ch
}

func (s *closedRecoveryStream) Error() error {
	return nil
}

func (s *closedRecoveryStream) TxnBuffer() *utility.TxnBuffer {
	return nil
}

func (s *closedRecoveryStream) Close() error {
	return nil
}

type blockingRecoveryStream struct {
	ch        chan message.ImmutableMessage
	closed    chan struct{}
	closeOnce sync.Once
}

func (s *blockingRecoveryStream) Chan() <-chan message.ImmutableMessage {
	return s.ch
}

func (s *blockingRecoveryStream) Error() error {
	return nil
}

func (s *blockingRecoveryStream) TxnBuffer() *utility.TxnBuffer {
	return nil
}

func (s *blockingRecoveryStream) Close() error {
	s.closeOnce.Do(func() { close(s.closed) })
	return nil
}

func TestRecoveryStorageCloseWaitsForLiveScanner(t *testing.T) {
	checkpoint := &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  1,
	}
	storage := newTestRecoveryStorage(t, checkpoint)
	storage.cfg.persistInterval = time.Hour
	stream := &blockingRecoveryStream{
		ch:     make(chan message.ImmutableMessage),
		closed: make(chan struct{}),
	}
	storage.recoveryStream = stream
	storage.startLiveScanner()
	go storage.backgroundTask()

	storage.Close()

	select {
	case <-stream.closed:
	default:
		t.Fatal("live scanner is still running after recovery storage close")
	}
}

func TestRecoveryStorageCloseCancelsAndWaitsForTasks(t *testing.T) {
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  1,
	})
	storage.cfg.persistInterval = time.Hour
	started := make(chan struct{})
	stopped := make(chan struct{})
	storage.taskScheduler.Submit(nodeschedulerTaskFunc(func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		close(stopped)
		return ctx.Err()
	}))
	<-started
	go storage.backgroundTask()

	storage.Close()

	select {
	case <-stopped:
	default:
		t.Fatal("recovery task is still running after recovery storage close")
	}
}

func TestRecoveryStorageReusesStartupStream(t *testing.T) {
	resource.InitForTest(t)
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1), TimeTick: 1,
	})
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()
	mutable, err := message.NewRecoveryBarrierMessageBuilderV2().WithVChannel("").
		WithHeader(&message.RecoveryBarrierMessageHeader{}).
		WithBody(&message.RecoveryBarrierMessageBody{}).BuildMutable()
	require.NoError(t, err)
	barrier := mutable.WithTimeTick(3).WithLastConfirmed(walimplstest.NewTestMessageID(2)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(3))
	stream := &blockingRecoveryStream{ch: make(chan message.ImmutableMessage, 2), closed: make(chan struct{})}
	stream.ch <- barrier
	builder := &recordingRecoveryStreamBuilder{stream: stream}
	snapshot, err := storage.runBoundedRecovery(context.Background(), builder, barrier)
	require.NoError(t, err)
	require.NotNil(t, snapshot)
	require.Same(t, stream, storage.recoveryStream)
	require.Equal(t, barrier, builder.param.RecoveryBarrier)
	select {
	case <-stream.closed:
		t.Fatal("startup closed the live stream")
	default:
	}
	stream.ch <- newAckTestTimeTickMessage(t, 4, 4)
	close(stream.ch)
	storage.startLiveScanner()
	storage.scannerWG.Wait()
	require.Equal(t, uint64(4), storage.ackTracker.CompletedPoint().TimeTick)
	select {
	case <-stream.closed:
	default:
		t.Fatal("live scanner did not close its stream")
	}
}

func TestRecoveryStorageRejectsStreamEndingBeforeBarrier(t *testing.T) {
	resource.InitForTest(t)
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1), TimeTick: 1,
	})
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()
	_, err := storage.runBoundedRecovery(context.Background(), &recordingRecoveryStreamBuilder{}, newAckTestTimeTickMessage(t, 3, 3))
	require.ErrorContains(t, err, "ended before the startup barrier")
}

func TestRecoveryStorageSkipsCompletedBroadcasts(t *testing.T) {
	for _, replicated := range []bool{false, true} {
		t.Run("replicated="+strconv.FormatBool(replicated), func(t *testing.T) {
			resource.InitForTest(t)
			storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
				MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10,
			})
			defer storage.metrics.Close()
			defer storage.taskScheduler.Close()
			defer storage.broadcastAck.Close()
			// Observe the ACK dispatch boundary synchronously, without contacting
			// a coordinator. A completed broadcast must never reach this module.
			var acked []uint64
			patch := mockey.Mock((*broadcastAckModule).Accept).To(func(_ *broadcastAckModule, owner message.OwnedImmutableMessage, _ *anypb.Any) {
				if owner.Message().BroadcastHeader() != nil {
					acked = append(acked, owner.Message().TimeTick())
				}
				owner.Release()
			}).Build()
			defer patch.UnPatch()

			broadcast := func(id int64, tick uint64) message.ImmutableMessage {
				parts := message.NewCreateCollectionMessageBuilderV1().
					WithBroadcast([]string{funcutil.GetControlChannel("test")}).
					WithHeader(&message.CreateCollectionMessageHeader{CollectionId: id}).
					WithBody(&msgpb.CreateCollectionRequest{}).
					MustBuildBroadcast().WithBroadcastID(uint64(id)).SplitIntoMutableMessage()
				require.Len(t, parts, 1)
				if replicated {
					parts[0].WithReplicateHeader(&message.ReplicateHeader{
						ClusterID: "source", TimeTick: 9000 + tick,
						MessageID: walimplstest.NewTestMessageID(id), LastConfirmedMessageID: walimplstest.NewTestMessageID(1),
					})
				}
				return parts[0].WithTimeTick(tick).WithLastConfirmed(walimplstest.NewTestMessageID(1)).
					IntoImmutableMessage(walimplstest.NewTestMessageID(id))
			}
			barrier := message.NewRecoveryBarrierMessageBuilderV2().WithVChannel("").
				WithHeader(&message.RecoveryBarrierMessageHeader{}).
				WithBody(&message.RecoveryBarrierMessageBody{}).MustBuildMutable().
				WithTimeTick(20).WithLastConfirmed(walimplstest.NewTestMessageID(1)).
				IntoImmutableMessage(walimplstest.NewTestMessageID(5))
			stream := &blockingRecoveryStream{ch: make(chan message.ImmutableMessage, 4), closed: make(chan struct{})}
			// The physical replay starts before all three broadcasts, but the
			// durable local LSN already covers the first two (including equality).
			stream.ch <- broadcast(2, 9)
			stream.ch <- broadcast(3, 10)
			stream.ch <- broadcast(4, 11)
			stream.ch <- barrier
			builder := &recordingRecoveryStreamBuilder{stream: stream}
			snapshot, err := storage.runBoundedRecovery(t.Context(), builder, barrier)
			require.NoError(t, err)
			require.Equal(t, []uint64{11}, acked)
			require.Equal(t, uint64(20), snapshot.Checkpoint.TimeTick)
			require.True(t, builder.param.StartCheckpoint.EQ(walimplstest.NewTestMessageID(1)))

			stream.ch <- broadcast(6, 21)
			close(stream.ch)
			storage.startLiveScanner()
			storage.scannerWG.Wait()
			require.Equal(t, []uint64{11, 21}, acked, "new broadcasts still ACK after startup handoff")
		})
	}
}

func TestRecoveryStoragePreservesTxnAcrossCheckpoint(t *testing.T) {
	resource.InitForTest(t)
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10,
	})
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()
	defer storage.broadcastAck.Close()
	txnCtx := message.TxnContext{TxnID: 1, Keepalive: time.Minute}
	begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().WithTimeTick(8).WithLastConfirmed(walimplstest.NewTestMessageID(1)).
		WithTxnContext(txnCtx).IntoImmutableMessage(walimplstest.NewTestMessageID(2))
	body := message.NewInsertMessageBuilderV1().WithVChannel("v1").
		WithHeader(&message.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{}).
		MustBuildMutable().WithTimeTick(9).WithLastConfirmed(walimplstest.NewTestMessageID(1)).
		WithTxnContext(txnCtx).IntoImmutableMessage(walimplstest.NewTestMessageID(3))
	commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).
		MustBuildMutable().WithTimeTick(11).WithLastConfirmed(walimplstest.NewTestMessageID(1)).
		WithTxnContext(txnCtx).IntoImmutableMessage(walimplstest.NewTestMessageID(4))
	// Recovery receives the scanner's assembled transaction. Its older Begin
	// and Insert are retained; the commit's LSN determines observation.
	txn, err := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin)).
		Add(body).Build(message.MustAsImmutableCommitTxnMessageV2(commit))
	require.NoError(t, err)
	barrier := message.NewRecoveryBarrierMessageBuilderV2().WithVChannel("").
		WithHeader(&message.RecoveryBarrierMessageHeader{}).WithBody(&message.RecoveryBarrierMessageBody{}).
		MustBuildMutable().WithTimeTick(20).WithLastConfirmed(walimplstest.NewTestMessageID(1)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(5))
	stream := &blockingRecoveryStream{ch: make(chan message.ImmutableMessage, 2), closed: make(chan struct{})}
	stream.ch <- txn
	stream.ch <- barrier
	defer stream.Close()
	var observed []message.ImmutableMessage
	patch := mockey.Mock((*recoveryStorageImpl).observeMessage).To(func(_ *recoveryStorageImpl, _ context.Context, msg message.ImmutableMessage) error {
		observed = append(observed, msg)
		return nil
	}).Build()
	defer patch.UnPatch()
	_, err = storage.runBoundedRecovery(t.Context(), &recordingRecoveryStreamBuilder{stream: stream}, barrier)
	require.NoError(t, err)
	require.Equal(t, []message.ImmutableMessage{txn, barrier}, observed)
	require.Equal(t, 1, txn.Size())
}

func TestRecoveryStorageCompletesMessageWithoutConsumerRefs(t *testing.T) {
	checkpoint := &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  1,
	}
	storage := newTestRecoveryStorage(t, checkpoint)
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()
	lastConfirmed := walimplstest.NewTestMessageID(2)
	mutableMsg, err := message.NewTimeTickMessageBuilderV1().
		WithHeader(&message.TimeTickMessageHeader{}).
		WithVChannel("test-vchannel").
		WithBody(&msgpb.TimeTickMsg{}).
		BuildMutable()
	require.NoError(t, err)
	msg := mutableMsg.WithTimeTick(2).WithLastConfirmed(lastConfirmed).
		IntoImmutableMessage(walimplstest.NewTestMessageID(3))

	storage.observeMessage(context.Background(), msg)

	completed := storage.ackTracker.CompletedPoint()
	assert.True(t, lastConfirmed.EQ(completed.MessageID))
	assert.Equal(t, uint64(2), completed.TimeTick)
}

func TestRecoveryStorageSkipsNonPersistedTimeTick(t *testing.T) {
	checkpoint := &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  1,
	}
	storage := newTestRecoveryStorage(t, checkpoint)
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()

	// A persisted time tick advances the tracker as usual.
	mutableMsg, err := message.NewTimeTickMessageBuilderV1().
		WithHeader(&message.TimeTickMessageHeader{}).
		WithVChannel("test-vchannel").
		WithBody(&msgpb.TimeTickMsg{}).
		BuildMutable()
	require.NoError(t, err)
	persistedMsg := mutableMsg.WithTimeTick(2).WithLastConfirmed(walimplstest.NewTestMessageID(2)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(3))
	storage.observeMessage(context.Background(), persistedMsg)
	completed := storage.ackTracker.CompletedPoint()
	assert.True(t, walimplstest.NewTestMessageID(2).EQ(completed.MessageID))
	assert.Equal(t, uint64(2), completed.TimeTick)

	// A non-persisted heartbeat is skipped entirely: neither the tracker nor
	// the dirty counter moves.
	nonPersistedMsg, err := message.NewTimeTickMessageBuilderV1().
		WithHeader(&message.TimeTickMessageHeader{}).
		WithVChannel("test-vchannel").
		WithBody(&msgpb.TimeTickMsg{}).
		WithNotPersisted().
		BuildMutable()
	require.NoError(t, err)
	heartbeat := nonPersistedMsg.WithTimeTick(100).WithLastConfirmed(walimplstest.NewTestMessageID(100)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(101))
	dirtyBefore := storage.dirtyCounter
	storage.observeMessage(context.Background(), heartbeat)
	assert.Equal(t, dirtyBefore, storage.dirtyCounter)
	completed = storage.ackTracker.CompletedPoint()
	assert.True(t, walimplstest.NewTestMessageID(2).EQ(completed.MessageID))
	assert.Equal(t, uint64(2), completed.TimeTick)
}

func TestRecoveryStorageExposesVChannelRecoveryManager(t *testing.T) {
	checkpoint := &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  1,
	}
	storage := newTestRecoveryStorage(t, checkpoint)
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()

	manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
		PChannel: "test-pchannel",
		Runtime: moduleapi.Runtime{
			Scheduler: storage.taskScheduler,
			Notifier:  storage,
		},
	})
	require.NoError(t, err)
	storage.vchannelManager = manager

	assert.Same(t, manager, storage.VChannelManager())
}

func TestRecoveryStorageStartsVChannelDataRecovery(t *testing.T) {
	checkpoint := &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  1,
	}
	storage := newTestRecoveryStorage(t, checkpoint)
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()

	manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
		PChannel: "test-pchannel",
		VChannelMetas: map[string]*streamingpb.VChannelMeta{
			"v1": newRecoveryTestVChannelMeta("v1", 1),
			"v2": newRecoveryTestVChannelMeta("v2", 2),
		},
		Segments: map[int64]*streamingpb.SegmentAssignmentMeta{
			1: newRecoveryTestGrowingSegment("v1", 1, 1),
			2: newRecoveryTestGrowingSegment("v2", 2, 2),
		},
	})
	require.NoError(t, err)
	storage.vchannelManager = manager

	snapshot := storage.buildInitialRecoverySnapshot()

	require.NotNil(t, snapshot.WritePathRecovery)
	assert.Contains(t, snapshot.WritePathRecovery.VChannels, "v1")
	assert.Contains(t, snapshot.WritePathRecovery.VChannels, "v2")
	assert.Contains(t, snapshot.WritePathRecovery.GrowingSegments, int64(1))
	assert.Contains(t, snapshot.WritePathRecovery.GrowingSegments, int64(2))
}

func TestBuildInitialRecoverySnapshotUsesCanonicalState(t *testing.T) {
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  1,
	})
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()

	msg := newBroadcastAckMessageWith(t, message.NewAlterWALMessageBuilderV2().
		WithHeader(&message.AlterWALMessageHeader{
			TargetWalName: commonpb.WALName_Kafka,
			Config:        map[string]string{"bootstrap.servers": "localhost:9092"},
		}).
		WithBody(&message.AlterWALMessageBody{}).
		WithClusterLevelBroadcast(message.ClusterChannels{
			Channels:       []string{"test-pchannel"},
			ControlChannel: funcutil.GetControlChannel("test-pchannel"),
		}), 1, 20)
	storage.updatePChannelControl(msg)

	snapshot := storage.buildInitialRecoverySnapshot()

	require.NotNil(t, snapshot.WritePathRecovery)
	assert.NotNil(t, snapshot.WritePathRecovery.VChannels)
	assert.NotNil(t, snapshot.WritePathRecovery.GrowingSegments)
	require.NotNil(t, snapshot.PChannelControl)
	assert.Nil(t, snapshot.PChannelControl.GetAlterWalState())
	assert.Equal(t, uint64(1), snapshot.Checkpoint.TimeTick, "observing a switch must not rewrite the data checkpoint")
}

func TestRecoveryStorageConsumeDirtySnapshotDoesNotHoldLockWhileCollectingModules(t *testing.T) {
	checkpoint := &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(10),
		TimeTick:  100,
	}
	storage := newTestRecoveryStorage(t, checkpoint)
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()
	mock := mockey.Mock((*vchannel.PChannelRecoveryManager).ConsumeDirtySnapshots).To(func(
		*vchannel.PChannelRecoveryManager,
	) []moduleapi.DirtySnapshot {
		storage.NotifyModuleUpdated(moduleapi.ModuleNameVChannel)
		return nil
	}).Build()
	defer mock.UnPatch()

	done := make(chan struct{})
	go func() {
		_ = storage.consumeDirtySnapshot()
		close(done)
	}()

	require.Eventually(t, func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}, time.Second, 10*time.Millisecond)
}

func newRecoveryTestVChannelMeta(vchannel string, collectionID int64) *streamingpb.VChannelMeta {
	return &streamingpb.VChannelMeta{
		Vchannel: vchannel,
		State:    streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
			CollectionId: collectionID,
			Schemas: []*streamingpb.CollectionSchemaOfVChannel{
				{Schema: &schemapb.CollectionSchema{}},
			},
		},
	}
}

func newRecoveryTestGrowingSegment(vchannel string, collectionID, segmentID int64) *streamingpb.SegmentAssignmentMeta {
	return &streamingpb.SegmentAssignmentMeta{
		Vchannel:     vchannel,
		CollectionId: collectionID,
		SegmentId:    segmentID,
		State:        streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
		Stat:         &streamingpb.SegmentAssignmentStat{},
	}
}

func TestValidateRecoveredViewMetaNormalizesBackwardCompatibleDefaults(t *testing.T) {
	vchannel := &streamingpb.VChannelMeta{
		Vchannel: "v1",
		State:    streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
			CollectionId: 1,
			Partitions: []*streamingpb.PartitionInfoOfVChannel{
				{PartitionId: 10, State: streamingpb.PartitionState_PARTITION_STATE_NORMAL},
			},
			Schemas: []*streamingpb.CollectionSchemaOfVChannel{
				{
					Schema:             &schemapb.CollectionSchema{},
					State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
					CheckpointTimeTick: 1,
				},
			},
		},
		CheckpointTimeTick: 1,
	}
	segment := &streamingpb.SegmentAssignmentMeta{
		CollectionId:       1,
		PartitionId:        10,
		SegmentId:          100,
		Vchannel:           "v1",
		State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
		CheckpointTimeTick: 1,
		Stat: &streamingpb.SegmentAssignmentStat{
			CreateSegmentTimeTick: 1,
		},
	}

	err := validateRecoveredViewMeta(
		map[string]*streamingpb.VChannelMeta{"v1": vchannel},
		map[int64]*streamingpb.SegmentAssignmentMeta{100: segment},
		false,
	)

	require.NoError(t, err)
	require.NotNil(t, segment.GetPersistedStorage())
	for _, version := range []int64{0, 1, 2, 3, -1, 4} {
		segment.StorageVersion = version
		err := validateRecoveredViewMeta(map[string]*streamingpb.VChannelMeta{"v1": vchannel}, map[int64]*streamingpb.SegmentAssignmentMeta{100: segment}, false)
		if version < 0 || version > 3 {
			require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
		} else {
			require.NoError(t, err)
		}
	}
}

func TestValidateRecoveredViewMetaAllowsOnlyMigratedLegacySchemaBaseline(t *testing.T) {
	vchannel := &streamingpb.VChannelMeta{
		Vchannel: "v1",
		State:    streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
			CollectionId: 1,
			Partitions: []*streamingpb.PartitionInfoOfVChannel{
				{PartitionId: 10, State: streamingpb.PartitionState_PARTITION_STATE_NORMAL},
			},
			Schemas: []*streamingpb.CollectionSchemaOfVChannel{
				{
					Schema: &schemapb.CollectionSchema{},
					State:  streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
				},
			},
		},
		CheckpointTimeTick: 100,
	}

	err := validateRecoveredViewMeta(
		map[string]*streamingpb.VChannelMeta{"v1": vchannel},
		nil,
		false,
	)
	require.Error(t, err)

	err = validateRecoveredViewMeta(
		map[string]*streamingpb.VChannelMeta{"v1": vchannel},
		nil,
		true,
	)
	require.NoError(t, err)

	vchannel.CollectionInfo.Schemas = append(vchannel.CollectionInfo.Schemas, &streamingpb.CollectionSchemaOfVChannel{
		Schema: &schemapb.CollectionSchema{},
		State:  streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
	})
	err = validateRecoveredViewMeta(
		map[string]*streamingpb.VChannelMeta{"v1": vchannel},
		nil,
		true,
	)
	require.Error(t, err)
}

func TestMigrateLegacyRecoveryInfoUsesSafeCheckpoint(t *testing.T) {
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(&legacyMigrationCatalog{}))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	checkpoint := &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(100),
		TimeTick:  100,
		Magic:     utility.RecoveryMagicStreamingInitialized,
	}
	storage := newTestRecoveryStorage(t, checkpoint)
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()
	storage.SetLogger(mlog.With())
	vchannels := map[string]*streamingpb.VChannelMeta{
		"v1": newLegacyRecoveryTestVChannel("v1", 1, 10),
		"v2": newLegacyRecoveryTestVChannel("v2", 2, 20),
	}
	legacyPartitionBytes, err := proto.Marshal(&streamingpb.PartitionInfoOfVChannel{PartitionId: 10})
	require.NoError(t, err)
	require.NoError(t, proto.Unmarshal(legacyPartitionBytes, vchannels["v1"].CollectionInfo.Partitions[0]))
	require.Equal(t, streamingpb.PartitionState_PARTITION_STATE_UNKNOWN, vchannels["v1"].CollectionInfo.Partitions[0].GetState())

	checkpoints := map[string]*utility.WALCheckpoint{
		"v1": {MessageID: walimplstest.NewTestMessageID(80), TimeTick: 80},
		"v2": {MessageID: walimplstest.NewTestMessageID(20), TimeTick: 20},
	}
	getCheckpointMock := mockey.Mock((*recoveryStorageImpl).getLegacyChannelRecoveryInfo).To(func(
		_ *recoveryStorageImpl,
		_ context.Context,
		vchannel string,
	) (*utility.WALCheckpoint, []int64, error) {
		return checkpoints[vchannel].Clone(), nil, nil
	}).Build()
	defer getCheckpointMock.UnPatch()
	var persisted *utility.WALCheckpoint
	persistMock := mockey.Mock((*recoveryStorageImpl).persistLegacyRecoveryMigration).To(func(
		_ *recoveryStorageImpl,
		_ context.Context,
		snapshot *metastore.WALRecoverySnapshot,
	) error {
		require.Nil(t, snapshot.ConsumeCheckpoint)
		persisted = utility.NewWALCheckpointFromProto(snapshot.LegacyReplayAnchor)
		return nil
	}).Build()
	defer persistMock.UnPatch()

	migrated, err := storage.migrateLegacyRecoveryInfo(context.Background(), vchannels, nil)

	require.NoError(t, err)
	require.True(t, migrated)
	require.NotNil(t, persisted)
	assert.Zero(t, persisted.Magic)
	assert.True(t, walimplstest.NewTestMessageID(20).EQ(persisted.MessageID))
	assert.EqualValues(t, 20, persisted.TimeTick)
	assert.True(t, walimplstest.NewTestMessageID(20).EQ(storage.checkpoint.MessageID))
	assert.Equal(t, utility.RecoveryMagicRecoveryStorageV2, storage.checkpoint.Magic)
	assert.True(t, walimplstest.NewTestMessageID(20).EQ(storage.checkpoint.MessageID))
	completed := storage.ackTracker.CompletedPoint()
	assert.True(t, walimplstest.NewTestMessageID(20).EQ(completed.MessageID))
	assert.Zero(t, completed.TimeTick)
	assert.Equal(t, uint64(100), vchannels["v1"].GetCheckpointTimeTick())
	assert.Equal(t, streamingpb.PartitionState_PARTITION_STATE_NORMAL, vchannels["v1"].CollectionInfo.Partitions[0].GetState())
	assert.Equal(t, uint64(0), vchannels["v1"].CollectionInfo.Schemas[0].GetCheckpointTimeTick())
}

func TestRebuildLegacySegmentSnapshotUsesDataCoordDurableState(t *testing.T) {
	legacy := &streamingpb.SegmentAssignmentMeta{
		CollectionId:       1,
		PartitionId:        2,
		SegmentId:          3,
		Vchannel:           "v1",
		StorageVersion:     1,
		CheckpointTimeTick: 100,
		Stat: &streamingpb.SegmentAssignmentStat{
			MaxBinarySize:         1024,
			MaxRows:               1000,
			ModifiedRows:          100,
			ModifiedBinarySize:    200,
			BinlogCounter:         7,
			CreateSegmentTimeTick: 10,
		},
	}
	insertBinlog := &datapb.FieldBinlog{
		FieldID: 100,
		Binlogs: []*datapb.Binlog{{
			LogID:      11,
			MemorySize: 400,
		}},
	}
	statsBinlog := &datapb.FieldBinlog{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 12}}}
	bm25Binlog := &datapb.FieldBinlog{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 13}}}
	deltaBinlog := &datapb.FieldBinlog{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 14}}}
	statistics := &datapb.Statistics{InsertBinlogSize: 456, InsertBinlogCount: 1}
	durable := &datapb.SegmentInfo{
		ID:             3,
		CollectionID:   1,
		PartitionID:    2,
		InsertChannel:  "v1",
		NumOfRows:      40,
		State:          commonpb.SegmentState_Sealed,
		Level:          datapb.SegmentLevel_L1,
		StorageVersion: 2,
		DmlPosition:    &msgpb.MsgPosition{Timestamp: 50},
		Binlogs:        []*datapb.FieldBinlog{insertBinlog},
		Statslogs:      []*datapb.FieldBinlog{statsBinlog},
		Bm25Statslogs:  []*datapb.FieldBinlog{bm25Binlog},
		Deltalogs:      []*datapb.FieldBinlog{deltaBinlog},
		Stats:          statistics,
	}

	snapshot, err := rebuildLegacySegmentSnapshot(legacy, durable, 0)

	require.NoError(t, err)
	require.NotNil(t, snapshot)
	assert.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_SEALED, snapshot.GetState())
	assert.Equal(t, uint64(50), snapshot.GetCheckpointTimeTick())
	assert.Equal(t, uint64(40), snapshot.GetStat().GetModifiedRows())
	assert.Equal(t, uint64(456), snapshot.GetStat().GetModifiedBinarySize())
	assert.Equal(t, uint64(7), snapshot.GetStat().GetBinlogCounter())
	assert.Equal(t, uint64(1024), snapshot.GetStat().GetMaxBinarySize())
	assert.Equal(t, uint64(1000), snapshot.GetStat().GetMaxRows())
	assert.Equal(t, datapb.SegmentLevel_L1, snapshot.GetStat().GetLevel())
	assert.Equal(t, int64(2), snapshot.GetStorageVersion())
	v2 := snapshot.GetPersistedStorage().GetV2()
	require.Len(t, v2.GetBinlogs(), 1)
	require.True(t, proto.Equal(insertBinlog, v2.Binlogs[0]))
	require.True(t, proto.Equal(statsBinlog, v2.Statslogs[0]))
	require.True(t, proto.Equal(bm25Binlog, v2.Bm25Statslogs[0]))
	require.True(t, proto.Equal(deltaBinlog, v2.Deltalogs[0]))

	durable.StorageVersion = 3
	durable.ManifestPath = "manifest-path"
	insertBinlog.ChildFields = []int64{101, 100}
	insertBinlog.Format = "vortex"
	snapshot, err = rebuildLegacySegmentSnapshot(legacy, durable, 0)
	require.NoError(t, err)
	require.Nil(t, snapshot.GetPersistedStorage().GetV2())
	v3 := snapshot.GetPersistedStorage().GetV3()
	require.Equal(t, "manifest-path", v3.GetManifestPath())
	require.Len(t, v3.ColumnGroups, 1)
	require.True(t, proto.Equal(statistics, v3.Statistics))
	insertBinlog.ChildFields[0] = 999
	insertBinlog.Binlogs[0].LogID = 99
	deltaBinlog.Binlogs[0].LogID = 99
	statistics.InsertBinlogSize = 999
	require.EqualValues(t, 11, v2.Binlogs[0].Binlogs[0].LogID)
	require.EqualValues(t, 14, v2.Deltalogs[0].Binlogs[0].LogID)
	require.EqualValues(t, 456, v3.Statistics.InsertBinlogSize)
	require.True(t, proto.Equal(&streamingpb.ColumnGroupSplit{GroupId: 100, FieldIds: []int64{101, 100}, Format: "vortex"}, v3.ColumnGroups[0]))
}

func TestLegacyV3MigrationRequiresCompleteColumnGroups(t *testing.T) {
	first := &datapb.FieldBinlog{FieldID: 7, ChildFields: []int64{101, 100}, Format: "parquet"}
	second := &datapb.FieldBinlog{FieldID: 8, ChildFields: []int64{102}, Format: "vortex"}
	for _, tc := range []struct {
		name    string
		binlogs []*datapb.FieldBinlog
	}{
		{"no binlogs", nil},
		{"missing format", []*datapb.FieldBinlog{{FieldID: 7, ChildFields: first.ChildFields}}},
		{"blank format", []*datapb.FieldBinlog{first, {FieldID: 8, ChildFields: second.ChildFields, Format: " \t "}}},
		{"partial layout", []*datapb.FieldBinlog{first, {FieldID: 8, Format: "vortex"}}},
		{"nil entry", []*datapb.FieldBinlog{first, nil}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &datapb.SegmentInfo{
				ManifestPath: "manifest", Stats: &datapb.Statistics{InsertBinlogCount: 2}, Binlogs: tc.binlogs,
			}
			persisted, err := legacyPersistedStorage(info)
			require.NoError(t, err)
			v3 := persisted.GetV3()
			require.Equal(t, info.ManifestPath, v3.GetManifestPath())
			require.True(t, proto.Equal(info.Stats, v3.GetStatistics()))
			require.Nil(t, v3.GetColumnGroups(), "allow manifest recovery on the next write")
		})
	}

	info := &datapb.SegmentInfo{ManifestPath: "manifest", Binlogs: []*datapb.FieldBinlog{first, second}}
	persisted, err := legacyPersistedStorage(info)
	require.NoError(t, err)
	groups := persisted.GetV3().GetColumnGroups()
	require.Len(t, groups, len(info.Binlogs))
	for i, field := range info.Binlogs {
		require.Equal(t, field.FieldID, groups[i].GroupId)
		require.Equal(t, field.ChildFields, groups[i].FieldIds)
		require.Equal(t, field.Format, groups[i].Format)
	}
}

func TestRebuildLegacySegmentSnapshotTombstonesDurableTerminalSegment(t *testing.T) {
	legacy := &streamingpb.SegmentAssignmentMeta{
		CollectionId: 1,
		PartitionId:  2,
		SegmentId:    3,
		Vchannel:     "v1",
		Stat:         &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 10},
	}
	for _, state := range []commonpb.SegmentState{commonpb.SegmentState_Flushed, commonpb.SegmentState_Dropped} {
		snapshot, err := rebuildLegacySegmentSnapshot(legacy, &datapb.SegmentInfo{
			ID:            3,
			CollectionID:  1,
			PartitionID:   2,
			InsertChannel: "v1",
			State:         state,
		}, 0)
		require.NoError(t, err)
		assert.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED, snapshot.GetState())
	}
}

func TestRebuildLegacySegmentSnapshotRejectsOwnershipMismatch(t *testing.T) {
	legacy := &streamingpb.SegmentAssignmentMeta{
		CollectionId: 1,
		PartitionId:  2,
		SegmentId:    3,
		Vchannel:     "v1",
	}
	snapshot, err := rebuildLegacySegmentSnapshot(legacy, &datapb.SegmentInfo{
		ID:            3,
		CollectionID:  1,
		PartitionID:   2,
		InsertChannel: "other-vchannel",
		State:         commonpb.SegmentState_Growing,
	}, 0)
	require.Error(t, err)
	assert.Nil(t, snapshot)
}

func TestMigrateLegacyRecoveryInfoCapsGlobalCheckpointAtVChannelCheckpoint(t *testing.T) {
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(&legacyMigrationCatalog{}))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(100),
		TimeTick:  100,
		Magic:     utility.RecoveryMagicStreamingInitialized,
	})
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()
	storage.SetLogger(mlog.With())
	vchannels := map[string]*streamingpb.VChannelMeta{
		"v1": newLegacyRecoveryTestVChannel("v1", 1, 10),
	}
	getCheckpointMock := mockey.Mock((*recoveryStorageImpl).getLegacyChannelRecoveryInfo).To(func(
		*recoveryStorageImpl,
		context.Context,
		string,
	) (*utility.WALCheckpoint, []int64, error) {
		return &utility.WALCheckpoint{
			MessageID: walimplstest.NewTestMessageID(120),
			TimeTick:  120,
		}, nil, nil
	}).Build()
	defer getCheckpointMock.UnPatch()
	persistMock := mockey.Mock((*recoveryStorageImpl).persistLegacyRecoveryMigration).Return(nil).Build()
	defer persistMock.UnPatch()

	migrated, err := storage.migrateLegacyRecoveryInfo(context.Background(), vchannels, nil)

	require.NoError(t, err)
	require.True(t, migrated)
	assert.True(t, walimplstest.NewTestMessageID(100).EQ(storage.checkpoint.MessageID))
	assert.Zero(t, storage.checkpoint.TimeTick)
}

func TestMigrateLegacyRecoveryInfoFailsClosed(t *testing.T) {
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(&legacyMigrationCatalog{}))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(100),
		TimeTick:  100,
		Magic:     utility.RecoveryMagicStreamingInitialized,
	})
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()
	vchannels := map[string]*streamingpb.VChannelMeta{
		"v1": newLegacyRecoveryTestVChannel("v1", 1, 10),
	}
	getCheckpointMock := mockey.Mock((*recoveryStorageImpl).getLegacyChannelRecoveryInfo).Return(
		nil,
		nil,
		merr.ErrServiceNotReady,
	).Build()
	defer getCheckpointMock.UnPatch()
	persisted := false
	persistMock := mockey.Mock((*recoveryStorageImpl).persistLegacyRecoveryMigration).To(func(
		*recoveryStorageImpl,
		context.Context,
		*metastore.WALRecoverySnapshot,
	) error {
		persisted = true
		return nil
	}).Build()
	defer persistMock.UnPatch()

	migrated, err := storage.migrateLegacyRecoveryInfo(context.Background(), vchannels, nil)

	require.Error(t, err)
	assert.False(t, migrated)
	assert.False(t, persisted)
	assert.True(t, walimplstest.NewTestMessageID(100).EQ(storage.checkpoint.MessageID))
	assert.Equal(t, utility.RecoveryMagicStreamingInitialized, storage.checkpoint.Magic)
}

func TestMigrateLegacyRecoveryInfoInstallsCheckpointOnlyAfterPersist(t *testing.T) {
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(&legacyMigrationCatalog{}))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(100),
		TimeTick:  100,
		Magic:     utility.RecoveryMagicStreamingInitialized,
	})
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()
	vchannels := map[string]*streamingpb.VChannelMeta{
		"v1": newLegacyRecoveryTestVChannel("v1", 1, 10),
	}
	getCheckpointMock := mockey.Mock((*recoveryStorageImpl).getLegacyChannelRecoveryInfo).Return(
		&utility.WALCheckpoint{
			MessageID: walimplstest.NewTestMessageID(20),
			TimeTick:  20,
		},
		nil,
		nil,
	).Build()
	defer getCheckpointMock.UnPatch()
	persistMock := mockey.Mock((*recoveryStorageImpl).persistLegacyRecoveryMigration).Return(merr.ErrServiceNotReady).Build()
	defer persistMock.UnPatch()

	migrated, err := storage.migrateLegacyRecoveryInfo(context.Background(), vchannels, nil)

	require.Error(t, err)
	assert.False(t, migrated)
	assert.True(t, walimplstest.NewTestMessageID(100).EQ(storage.checkpoint.MessageID))
	assert.Equal(t, utility.RecoveryMagicStreamingInitialized, storage.checkpoint.Magic)
	completed := storage.ackTracker.CompletedPoint()
	assert.True(t, walimplstest.NewTestMessageID(100).EQ(completed.MessageID))
	assert.Equal(t, uint64(100), completed.TimeTick)
}

func TestMigrateLegacyRecoveryInfoSkipsCompletedMigration(t *testing.T) {
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(&legacyMigrationCatalog{}))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	checkpoint := &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(100),
		TimeTick:  100,
		Magic:     utility.RecoveryMagicRecoveryStorageV2,
	}
	storage := newTestRecoveryStorage(t, checkpoint)
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()
	getCheckpointMock := mockey.Mock((*recoveryStorageImpl).getLegacyChannelRecoveryInfo).To(func(
		*recoveryStorageImpl,
		context.Context,
		string,
	) (*utility.WALCheckpoint, []int64, error) {
		t.Fatal("completed migration must not query DataCoord")
		return nil, nil, nil
	}).Build()
	defer getCheckpointMock.UnPatch()

	migrated, err := storage.migrateLegacyRecoveryInfo(context.Background(), nil, nil)

	require.NoError(t, err)
	assert.False(t, migrated)
}

func TestMigrateLegacyRecoveryInfoWithoutActiveVChannels(t *testing.T) {
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(&legacyMigrationCatalog{}))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(100),
		TimeTick:  100,
		Magic:     utility.RecoveryMagicStreamingInitialized,
	})
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()
	storage.SetLogger(mlog.With())
	vchannel := newLegacyRecoveryTestVChannel("v1", 1, 10)
	vchannel.State = streamingpb.VChannelState_VCHANNEL_STATE_DROPPED
	vchannel.CheckpointTimeTick = 100
	getCheckpointMock := mockey.Mock((*recoveryStorageImpl).getLegacyChannelRecoveryInfo).To(func(
		*recoveryStorageImpl,
		context.Context,
		string,
	) (*utility.WALCheckpoint, []int64, error) {
		t.Fatal("dropped legacy vchannel must not query DataCoord")
		return nil, nil, nil
	}).Build()
	defer getCheckpointMock.UnPatch()
	persistMock := mockey.Mock((*recoveryStorageImpl).persistLegacyRecoveryMigration).Return(nil).Build()
	defer persistMock.UnPatch()

	migrated, err := storage.migrateLegacyRecoveryInfo(context.Background(), map[string]*streamingpb.VChannelMeta{
		"v1": vchannel,
	}, nil)

	require.NoError(t, err)
	require.True(t, migrated)
	assert.True(t, walimplstest.NewTestMessageID(100).EQ(storage.checkpoint.MessageID))
	assert.Zero(t, storage.checkpoint.TimeTick)
}

func TestMigrateLegacyRecoveryInfoSkipsDroppedLegacyVChannel(t *testing.T) {
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(&legacyMigrationCatalog{}))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(100),
		TimeTick:  100,
		Magic:     utility.RecoveryMagicStreamingInitialized,
	})
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()
	storage.SetLogger(mlog.With())
	vchannels := map[string]*streamingpb.VChannelMeta{
		"v1": newLegacyRecoveryTestVChannel("v1", 1, 10),
		"v2": newLegacyRecoveryTestVChannel("v2", 2, 20),
	}
	segments := map[int64]*streamingpb.SegmentAssignmentMeta{
		3: {
			CollectionId: 1, PartitionId: 10, SegmentId: 3, Vchannel: "v1",
			State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
			Stat: &streamingpb.SegmentAssignmentStat{
				CreateSegmentTimeTick: 10,
			},
			CheckpointTimeTick: 30,
			PersistedStorage:   &streamingpb.L1SegmentPersistedStorage{},
		},
	}
	checkpoints := map[string]*utility.WALCheckpoint{
		"v2": {MessageID: walimplstest.NewTestMessageID(50), TimeTick: 50},
	}
	getCheckpointMock := mockey.Mock((*recoveryStorageImpl).getLegacyChannelRecoveryInfo).To(func(
		_ *recoveryStorageImpl,
		_ context.Context,
		vchannel string,
	) (*utility.WALCheckpoint, []int64, error) {
		if vchannel == "v1" {
			// DataCoord reports the dropped sentinel for a collection whose
			// legacy catalog entry never recorded the close.
			return nil, nil, errors.Wrapf(errLegacyVChannelDropped, "active legacy vchannel %s is dropped in DataCoord", vchannel)
		}
		return checkpoints[vchannel].Clone(), nil, nil
	}).Build()
	defer getCheckpointMock.UnPatch()
	var persistedV1State streamingpb.VChannelState
	var persistedV2State streamingpb.VChannelState
	var persistedRemovedSegmentIDs []int64
	persistedSeg3 := true
	persistMock := mockey.Mock((*recoveryStorageImpl).persistLegacyRecoveryMigration).To(func(
		_ *recoveryStorageImpl,
		_ context.Context,
		snapshot *metastore.WALRecoverySnapshot,
	) error {
		// Copy the values before mockey releases the argument frame.
		persistedV1State = snapshot.VChannels["v1"].GetState()
		persistedV2State = snapshot.VChannels["v2"].GetState()
		persistedRemovedSegmentIDs = append([]int64(nil), snapshot.RemovedSegmentIDs...)
		_, persistedSeg3 = snapshot.SegmentAssignments[3]
		return nil
	}).Build()
	defer persistMock.UnPatch()

	migrated, err := storage.migrateLegacyRecoveryInfo(context.Background(), vchannels, segments)

	require.NoError(t, err)
	require.True(t, migrated)
	// The vchannel dropped in DataCoord is reconciled as DROPPED instead of
	// failing the whole pchannel recovery.
	assert.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_DROPPED, vchannels["v1"].GetState())
	assert.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, vchannels["v2"].GetState())
	// Its allocations leave the view and are scheduled for catalog removal.
	assert.NotContains(t, segments, int64(3))
	assert.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_DROPPED, persistedV1State)
	assert.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, persistedV2State)
	assert.Contains(t, persistedRemovedSegmentIDs, int64(3))
	assert.False(t, persistedSeg3)
	// The remaining vchannel still drives the migrated checkpoint.
	assert.True(t, walimplstest.NewTestMessageID(50).EQ(storage.checkpoint.MessageID))
	assert.Equal(t, utility.RecoveryMagicRecoveryStorageV2, storage.checkpoint.Magic)
}

func TestMigrateLegacyRecoveryInfoSkipsOnlyDroppedLegacyVChannels(t *testing.T) {
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(&legacyMigrationCatalog{}))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(100),
		TimeTick:  100,
		Magic:     utility.RecoveryMagicStreamingInitialized,
	})
	defer storage.metrics.Close()
	defer storage.taskScheduler.Close()
	storage.SetLogger(mlog.With())
	vchannels := map[string]*streamingpb.VChannelMeta{
		"v1": newLegacyRecoveryTestVChannel("v1", 1, 10),
	}
	getCheckpointMock := mockey.Mock((*recoveryStorageImpl).getLegacyChannelRecoveryInfo).To(func(
		_ *recoveryStorageImpl,
		_ context.Context,
		vchannel string,
	) (*utility.WALCheckpoint, []int64, error) {
		if vchannel == "v1" {
			return nil, nil, errLegacyVChannelDropped
		}
		t.Fatalf("unexpected vchannel %s", vchannel)
		return nil, nil, nil
	}).Build()
	defer getCheckpointMock.UnPatch()
	var persistedV1State streamingpb.VChannelState
	persistMock := mockey.Mock((*recoveryStorageImpl).persistLegacyRecoveryMigration).To(func(
		_ *recoveryStorageImpl,
		_ context.Context,
		snapshot *metastore.WALRecoverySnapshot,
	) error {
		// Capture by value: mockey reuses the argument frame after return.
		persistedV1State = snapshot.VChannels["v1"].GetState()
		return nil
	}).Build()
	defer persistMock.UnPatch()

	migrated, err := storage.migrateLegacyRecoveryInfo(context.Background(), vchannels, nil)

	require.NoError(t, err)
	require.True(t, migrated)
	// With every legacy vchannel dropped in DataCoord, the migration commits
	// them as DROPPED and keeps the safe pchannel checkpoint.
	assert.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_DROPPED, vchannels["v1"].GetState())
	assert.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_DROPPED, persistedV1State)
	assert.True(t, walimplstest.NewTestMessageID(100).EQ(storage.checkpoint.MessageID))
	assert.Zero(t, storage.checkpoint.TimeTick)
}

func TestLegacyCheckpointFromPosition(t *testing.T) {
	messageID := rmq.NewRmqID(42)
	mqMessageID := messageadaptor.MustGetMQWrapperIDFromMessage(messageID)
	checkpoint, err := legacyCheckpointFromPosition("v1", &msgpb.MsgPosition{
		MsgID:     mqMessageID.Serialize(),
		Timestamp: 100,
		WALName:   commonpb.WALName_RocksMQ,
	}, message.WALNameRocksmq)
	require.NoError(t, err)
	require.NotNil(t, checkpoint)
	assert.True(t, messageID.EQ(checkpoint.MessageID))
	assert.Equal(t, uint64(100), checkpoint.TimeTick)

	_, err = legacyCheckpointFromPosition("v1", &msgpb.MsgPosition{
		MsgID:     mqMessageID.Serialize(),
		Timestamp: 100,
		WALName:   commonpb.WALName_Kafka,
	}, message.WALNameRocksmq)
	require.Error(t, err)

	_, err = legacyCheckpointFromPosition("v1", nil, message.WALNameRocksmq)
	require.Error(t, err)

	_, err = legacyCheckpointFromPosition("v1", &msgpb.MsgPosition{}, message.WALNameRocksmq)
	require.Error(t, err)

	_, err = legacyCheckpointFromPosition("v1", &msgpb.MsgPosition{
		MsgID:     []byte{1, 2, 3},
		Timestamp: 100,
	}, message.WALNameUnknown)
	require.Error(t, err)

	// The DataCoord dropped sentinel (empty MsgID, MaxUint64 timestamp)
	// surfaces the dropped signal instead of a data integrity failure.
	_, err = legacyCheckpointFromPosition("v1", &msgpb.MsgPosition{
		MsgID:     nil,
		Timestamp: math.MaxUint64,
	}, message.WALNameRocksmq)
	require.True(t, errors.Is(err, errLegacyVChannelDropped))

	// Woodpecker encodes (SegmentId=0, EntryId=0) as empty protobuf bytes;
	// a valid timestamp decodes to (0,0) regardless of whether WALName is populated on MsgPosition.
	zeroWPID := wp.NewWpID(&wplog.LogMessageId{SegmentId: 0, EntryId: 0})
	for _, posWALName := range []commonpb.WALName{commonpb.WALName_WoodPecker, commonpb.WALName_Unknown} {
		wpCP, err := legacyCheckpointFromPosition("v1", &msgpb.MsgPosition{
			MsgID:     nil,
			Timestamp: 200,
			WALName:   posWALName,
		}, message.WALNameWoodpecker)
		require.NoError(t, err)
		require.NotNil(t, wpCP)
		assert.True(t, zeroWPID.EQ(wpCP.MessageID))
		assert.Equal(t, uint64(200), wpCP.TimeTick)
	}

	// Empty Woodpecker MsgID with zero timestamp or mismatched WALName is still rejected.
	_, err = legacyCheckpointFromPosition("v1", &msgpb.MsgPosition{
		MsgID:     nil,
		Timestamp: 0,
		WALName:   commonpb.WALName_WoodPecker,
	}, message.WALNameWoodpecker)
	require.Error(t, err)

	_, err = legacyCheckpointFromPosition("v1", &msgpb.MsgPosition{
		MsgID:     nil,
		Timestamp: 200,
		WALName:   commonpb.WALName_Kafka,
	}, message.WALNameWoodpecker)
	require.Error(t, err)

	// Dropped sentinel on Woodpecker still reports dropped rather than (0,0).
	_, err = legacyCheckpointFromPosition("v1", &msgpb.MsgPosition{
		MsgID:     nil,
		Timestamp: math.MaxUint64,
		WALName:   commonpb.WALName_WoodPecker,
	}, message.WALNameWoodpecker)
	require.True(t, errors.Is(err, errLegacyVChannelDropped))
}

func newLegacyRecoveryTestVChannel(vchannel string, collectionID, partitionID int64) *streamingpb.VChannelMeta {
	return &streamingpb.VChannelMeta{
		Vchannel: vchannel,
		State:    streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
			CollectionId: collectionID,
			Partitions: []*streamingpb.PartitionInfoOfVChannel{
				{PartitionId: partitionID},
			},
			Schemas: []*streamingpb.CollectionSchemaOfVChannel{
				{
					Schema: &schemapb.CollectionSchema{},
					State:  streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
				},
			},
		},
	}
}

func TestInitialCheckpointFromLastTimeTickMessage(t *testing.T) {
	lastConfirmed := walimplstest.NewTestMessageID(20)
	mutableMsg, err := message.NewTimeTickMessageBuilderV1().
		WithHeader(&message.TimeTickMessageHeader{}).
		WithVChannel("test-vchannel").
		WithBody(&msgpb.TimeTickMsg{}).
		BuildMutable()
	require.NoError(t, err)
	msg := mutableMsg.WithTimeTick(200).WithLastConfirmed(lastConfirmed).
		IntoImmutableMessage(walimplstest.NewTestMessageID(21))

	checkpoint := InitialCheckpointFromBarrier(msg)

	require.NotNil(t, checkpoint)
	assert.True(t, lastConfirmed.EQ(checkpoint.MessageID))
	assert.Equal(t, uint64(200), checkpoint.TimeTick)
	assert.Equal(t, utility.RecoveryMagicRecoveryStorageV2, checkpoint.Magic)
}

func newBroadcastAckMessage(t *testing.T, builder interface {
	MustBuildBroadcast() message.BroadcastMutableMessage
},
) message.ImmutableMessage {
	return newBroadcastAckMessageWith(t, builder, 1, 10)
}

// TestRecoverRecoveryStorageFailureReleasesResources covers the second-phase
// failure path: recoverRecoveryInfoFromMeta succeeded (modules started), but
// runBoundedRecovery failed. The half-built storage must release the started
// goroutines and schedulers, including the shared L0 age check, rather than
// leaving background work running against a dead store.
func TestRecoverRecoveryStorageFailureReleasesResources(t *testing.T) {
	nodeScheduler := nodescheduler.New(4)
	t.Cleanup(nodeScheduler.Close)
	rs := newRecoveryStorage(
		types.PChannelInfo{Name: "test-pchannel"},
		&utility.WALCheckpoint{
			MessageID: walimplstest.NewTestMessageID(10),
			TimeTick:  10,
			Magic:     utility.RecoveryMagicRecoveryStorageV2,
		},
		WithNodeScheduler(nodeScheduler), WithWriterCatalog(testRecoveryWriter{}),
	)
	manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
		PChannel: "test-pchannel",
		Runtime: moduleapi.Runtime{
			Scheduler: rs.taskScheduler,
			Notifier:  rs,
		},
	})
	require.NoError(t, err)
	rs.vchannelManager = manager
	rs.installCheckpoint(rs.checkpoint)

	// First phase succeeds, second phase fails: exactly the path that used to
	// leak the started modules.
	metaMock := mockey.Mock((*recoveryStorageImpl).recoverRecoveryInfoFromMeta).To(func(
		_ *recoveryStorageImpl, _ context.Context, _ types.PChannelInfo,
	) error {
		return nil
	}).Build()
	defer metaMock.UnPatch()
	stream := &blockingRecoveryStream{ch: make(chan message.ImmutableMessage), closed: make(chan struct{})}
	boundedMock := mockey.Mock((*recoveryStorageImpl).runBoundedRecovery).To(func(
		storage *recoveryStorageImpl, _ context.Context, _ RecoveryStreamBuilder, _ message.ImmutableMessage,
	) (*RecoverySnapshot, error) {
		storage.recoveryStream = stream
		return nil, errors.New("injected bounded recovery failure")
	}).Build()
	defer boundedMock.UnPatch()

	storage, snapshot, err := RecoverRecoveryStorage(context.Background(), &recordingRecoveryStreamBuilder{}, rs.checkpoint, nil)
	require.Error(t, err)
	assert.Nil(t, storage)
	assert.Nil(t, snapshot)
	select {
	case <-stream.closed:
	default:
		t.Fatal("failed recovery retained its scanner")
	}
}

// immediateTaskScheduler runs every submitted task synchronously, so a
// RequestFlushThrough completes the write before it returns.
type immediateTaskScheduler struct{}

func (immediateTaskScheduler) Submit(task nodescheduler.Task, opts ...nodescheduler.Option) nodescheduler.TaskHandle {
	_ = task.Execute(context.Background())
	return immediateTaskHandle{}
}

type immediateTaskHandle struct{}

func (immediateTaskHandle) Cancel() {}

func (immediateTaskHandle) Wait(context.Context) error { return nil }

// newRecoveryTestDeleteMessage builds a delete message of the given vchannel
// with MessageID = timetick+1 and LastConfirmedMessageID = timetick.
func newRecoveryTestDeleteMessage(t *testing.T, vchannel string, timetick uint64) message.ImmutableMessage {
	t.Helper()
	mutableMsg := message.NewDeleteMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).
		WithBody(&msgpb.DeleteRequest{
			Base:         &commonpb.MsgBase{MsgType: commonpb.MsgType_Delete},
			CollectionID: 1,
			PartitionID:  10,
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{100}}}},
			Timestamps:   []uint64{timetick},
		}).
		MustBuildMutable()
	return mutableMsg.WithTimeTick(timetick).
		WithLastConfirmed(walimplstest.NewTestMessageID(int64(timetick))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(timetick + 1)))
}

// newSummaryManagerWithStagedDelete builds a summary manager with one staged
// (not yet durable) delete record: the record pins the summary's confirmation
// frontier at its last-confirmed message.
func newSummaryManagerWithStagedDelete(t *testing.T, vchannel string, timetick uint64) *walsummary.Manager {
	t.Helper()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	store := walsummary.NewStore(cm, "test-pchannel-summary", 1)
	manager := walsummary.NewManager(walsummary.ManagerConfig{
		PChannel:          "test-pchannel-summary",
		Term:              1,
		Store:             store,
		Runtime:           moduleapi.Runtime{Scheduler: immediateTaskScheduler{}},
		FlushMaxBytes:     1 << 20,
		MaxRetentionBytes: 1 << 30,
	})
	require.NoError(t, manager.Restore(context.Background()))
	manager.ObserveMessage(context.Background(), newAckTestTimeTickMessage(t, timetick-1, int64(timetick-2)))
	msg := newRecoveryTestDeleteMessage(t, vchannel, timetick)
	owner := message.NewOwnedImmutableMessage(msg, func() {})
	retained := owner.Clone()
	manager.ObserveMessage(context.Background(), retained.Message())
	retained.Release()
	owner.Release()
	require.Positive(t, manager.LastAcked())
	return manager
}

func TestRecoverySummaryBacklogRequiresTailPressure(t *testing.T) {
	for _, timeout := range []time.Duration{time.Millisecond, 0} {
		t.Run(timeout.String(), func(t *testing.T) {
			rs := newTestRecoveryStorage(t, &utility.WALCheckpoint{
				MessageID: walimplstest.NewTestMessageID(1),
				TimeTick:  10,
				Magic:     utility.RecoveryMagicRecoveryStorageV2,
			})
			rs.cfg.ackStallTimeout = timeout
			rs.cfg.persistInterval = time.Millisecond
			rs.summaryManager = newSummaryManagerWithStagedDelete(t, "test-vchannel", 50)
			rs.ackTracker.Track(newAckTestTimeTickMessage(t, 49, 48)).Release()
			rs.ackTracker.Track(newAckTestTimeTickMessage(t, 50, 50)).Release()
			rs.ackTracker.Track(newAckTestTimeTickMessage(t, 100, 99)).Release()
			require.Zero(t, rs.ackTracker.Pending())
			require.Equal(t, uint64(49), rs.consumeDirtySnapshot().Checkpoint.TimeTick)
			t.Cleanup(func() {
				rs.backgroundTaskNotifier.Cancel()
				rs.summaryWG.Wait()
				rs.closeRecoveryResources()
			})
			rs.startSummaryWorkers()
			require.Never(t, func() bool {
				return rs.summaryManager.LastAcked() == 50
			}, 1100*time.Millisecond, time.Millisecond,
				"neither syncPeriod nor the checkpoint interval may seal Summary")
			rs.tailController.UpdateTrackerFrontiers(rs.cfg.flushSizeBytes, rs.cfg.flushSizeBytes, 0, time.Time{})
			require.Eventually(t, func() bool {
				return rs.summaryManager.LastAcked() == 50
			}, 3*time.Second, time.Millisecond)
			require.Equal(t, uint64(50), rs.consumeDirtySnapshot().Checkpoint.TimeTick,
				"summary-only backlog must release the candidate without new WAL messages")
		})
	}
}

func TestFlushThresholdsPersistCompletedSummaryWithoutLimiting(t *testing.T) {
	for _, name := range []string{"message-count", "idle-size", "size"} {
		t.Run(name, func(t *testing.T) {
			rs := newTestRecoveryStorage(t, &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10})
			rs.cfg.flushSizeBytes = 0
			rs.cfg.flushMessageCount = 3
			rs.cfg.flushIdleMinBytes = 0
			rs.cfg.flushIdleTimeout = 0
			if name != "message-count" {
				rs.cfg.flushMessageCount = 0
			}
			if name == "size" {
				rs.cfg.flushSizeBytes = 1
			}
			if name == "idle-size" {
				rs.cfg.flushIdleMinBytes = 1
				rs.cfg.flushIdleTimeout = time.Nanosecond
			}
			limiter := &recordingRecoveryTailRateLimiter{}
			rs.tailController = newRecoveryTailController(rs.cfg, limiter, rs.metrics)
			rs.summaryManager = newSummaryManagerWithStagedDelete(t, "test-vchannel", 50)
			for _, tt := range []uint64{49, 50, 100} {
				rs.ackTracker.Track(newAckTestTimeTickMessage(t, tt, int64(tt))).Release()
			}
			rs.refreshRecoveryTail()
			require.Zero(t, rs.ackTracker.Pending())
			require.Less(t, rs.Metrics().RecoveryTailBytes, rs.cfg.tailLowWatermarkBytes)
			require.True(t, rs.tailController.ShouldFlush())
			rs.startSummaryWorkers()
			t.Cleanup(func() {
				rs.backgroundTaskNotifier.Cancel()
				rs.summaryWG.Wait()
				rs.closeRecoveryResources()
			})
			require.Eventually(t, func() bool { return rs.summaryManager.LastAcked() == 50 }, 5*time.Second, time.Millisecond)
			snapshot := rs.consumeDirtySnapshot()
			require.Equal(t, uint64(50), snapshot.Checkpoint.TimeTick)
			require.Equal(t, uint64(2), snapshot.LogicalEndMessageCount, "count and bytes must stop at the Summary-gated checkpoint")
			actions, _ := limiter.snapshot()
			require.Empty(t, actions, "Summary persistence must not change append admission")
		})
	}
}

func TestFlushRequestsReachVChannelPersistence(t *testing.T) {
	for _, name := range []string{"message-count", "idle-size", "size", "limiter-recovery"} {
		t.Run(name, func(t *testing.T) {
			rs := newTestRecoveryStorage(t, &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10})
			rs.cfg.ackStallTimeout = time.Hour // Isolate flushing from the ordinary age trigger.
			rs.cfg.flushSizeBytes = 0
			rs.cfg.flushMessageCount = 0
			rs.cfg.flushIdleMinBytes = 0
			rs.cfg.flushIdleTimeout = 0
			switch name {
			case "message-count":
				rs.cfg.flushMessageCount = 1
			case "size":
				rs.cfg.flushSizeBytes = 1
			case "idle-size":
				rs.cfg.flushIdleMinBytes = 1
				rs.cfg.flushIdleTimeout = time.Nanosecond
			}
			limiter := &recordingRecoveryTailRateLimiter{}
			rs.tailController = newRecoveryTailController(rs.cfg, limiter, rs.metrics)
			owner := rs.ackTracker.Track(newRecoveryTestDeleteMessage(t, "test-vchannel", 50))
			defer owner.Release()
			rs.refreshRecoveryTail()
			if name == "limiter-recovery" {
				rs.tailController.UpdateTrackerFrontiers(8<<30, 0, 100, time.Now())
				rs.tailController.Publish(3<<30, 0)
				require.True(t, rs.tailController.ShouldFlush(), "persistence must continue through the 5GB gap")
			}
			requested := make(chan struct {
				vchannel string
				through  uint64
			}, 1)
			// Recovery-tail flush triggers use the pressure persistence path.
			mock := mockey.Mock((*vchannel.PChannelRecoveryManager).RequestPersistThroughUnderPressure).To(func(
				_ *vchannel.PChannelRecoveryManager, vc string, through uint64,
			) {
				requested <- struct {
					vchannel string
					through  uint64
				}{vc, through}
			}).Build()
			defer mock.UnPatch()
			defer func() {
				rs.backgroundTaskNotifier.Cancel()
				rs.ackTrackerWG.Wait()
				rs.closeRecoveryResources()
			}()
			rs.startAckTracker()
			select {
			case request := <-requested:
				require.Equal(t, "test-vchannel", request.vchannel)
				require.Equal(t, uint64(50), request.through)
			case <-time.After(3 * time.Second):
				t.Fatal("flush trigger did not reach the VChannel persistence path")
			}
			actions, _ := limiter.snapshot()
			if name == "limiter-recovery" {
				require.Equal(t, []recoveryTailAction{recoveryTailActionSlowdown}, actions)
			} else {
				require.Empty(t, actions)
			}
		})
	}
}

func TestSummaryKeepsFlushingUntilLimiterRecovery(t *testing.T) {
	rs := newTestRecoveryStorage(t, &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10})
	rs.cfg.flushSizeBytes = 6 << 30
	rs.cfg.flushMessageCount = 0
	rs.cfg.flushIdleMinBytes = 0
	limiter := &recordingRecoveryTailRateLimiter{}
	rs.tailController = newRecoveryTailController(rs.cfg, limiter, rs.metrics)
	rs.summaryManager = newSummaryManagerWithStagedDelete(t, "cold", 50)
	rs.ackTracker.Track(newAckTestTimeTickMessage(t, 49, 48)).Release()
	cold := rs.ackTracker.Track(newRecoveryTestDeleteMessage(t, "cold", 50))
	hot := newRecoveryTestDeleteMessage(t, "hot", 60)
	rs.summaryManager.ObserveMessage(context.Background(), hot)
	rs.ackTracker.Track(hot).Release()
	rs.tailController.UpdateTrackerFrontiers(8<<30, 0, 100, time.Now())
	rs.tailController.Publish(3<<30, 0)
	require.True(t, rs.tailController.ShouldFlush())
	rs.startSummaryWorkers()
	t.Cleanup(func() {
		rs.backgroundTaskNotifier.Cancel()
		rs.summaryWG.Wait()
		rs.closeRecoveryResources()
	})
	require.Never(t, func() bool { return len(rs.summaryManager.Manifest().GetChunks()) > 0 }, 2100*time.Millisecond, 10*time.Millisecond,
		"tail pressure alone must not seal hot writes while the cold VChannel pins the checkpoint")
	cold.Release()
	require.Eventually(t, func() bool { return rs.summaryManager.LastAcked() == 60 }, 3*time.Second, time.Millisecond,
		"Summary must still seal below 6GB while append admission needs to reach 4GB")
	require.Len(t, rs.summaryManager.Manifest().GetChunks(), 1)
	require.Equal(t, uint64(60), rs.consumeDirtySnapshot().Checkpoint.TimeTick)
	rs.tailController.Publish(4<<30, 0)
	require.False(t, rs.tailController.ShouldFlush())
	actions, _ := limiter.snapshot()
	require.Equal(t, []recoveryTailAction{recoveryTailActionSlowdown, recoveryTailActionRecover}, actions)
}

func TestAckTrackerStallDoesNotFlushSummary(t *testing.T) {
	rs := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  10,
		Magic:     utility.RecoveryMagicRecoveryStorageV2,
	})
	rs.summaryManager = newSummaryManagerWithStagedDelete(t, "test-vchannel", 50)
	rs.installCheckpoint(rs.checkpoint)
	rs.cfg.ackStallTimeout = time.Millisecond
	owner := rs.ackTracker.Track(newRecoveryTestDeleteMessage(t, "test-vchannel", 50))
	defer owner.Release()
	requested := make(chan uint64, 1)
	mock := mockey.Mock((*vchannel.PChannelRecoveryManager).RequestPersistThrough).To(func(
		_ *vchannel.PChannelRecoveryManager, _ string, through uint64,
	) {
		requested <- through
	}).Build()
	defer mock.UnPatch()
	defer func() {
		rs.backgroundTaskNotifier.Cancel()
		rs.ackTrackerWG.Wait()
		rs.closeRecoveryResources()
	}()
	rs.startAckTracker()
	select {
	case through := <-requested:
		require.Equal(t, uint64(50), through)
	case <-time.After(time.Second):
		t.Fatal("stalled VChannel did not receive a persistence request")
	}
	rs.backgroundTaskNotifier.Cancel()
	rs.ackTrackerWG.Wait()
	require.Equal(t, uint64(49), rs.summaryManager.LastAcked(),
		"VChannel persistence requests must not seal the staged Summary")
	require.Empty(t, rs.summaryManager.Manifest().GetChunks())
}

// TestConsumeDirtySnapshotMergesSummaryLastAcked verifies the persisted
// checkpoint never advances past the summary's confirmation frontier: the ack
// tracker has confirmed a newer message, but a delete record staged in the
// summary is not durable yet, so the checkpoint must stay at the summary's
// frontier.
func TestConsumeDirtySnapshotSelectsTrackedPositionThroughSummary(t *testing.T) {
	storage := newTestRecoveryStorage(t, &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10, Magic: utility.RecoveryMagicRecoveryStorageV2})
	summary := newSummaryManagerWithStagedDelete(t, "test-vchannel", 50)
	storage.summaryManager = summary
	storage.ackTracker.Track(newAckTestTimeTickMessage(t, 49, 48)).Release()
	storage.ackTracker.Track(newAckTestTimeTickMessage(t, 50, 50)).Release()
	storage.ackTracker.Track(newAckTestTimeTickMessage(t, 100, 99)).Release()
	snapshot := storage.consumeDirtySnapshot()
	require.NotNil(t, snapshot)
	require.Equal(t, uint64(49), snapshot.Checkpoint.TimeTick)
	require.Equal(t, int64(48), messageIDIntForRecoveryTest(snapshot.Checkpoint.MessageID))
	firstOffset := snapshot.LogicalEndOffset
	summary.RequestFlushThrough(50)
	require.Equal(t, uint64(50), summary.LastAcked())
	snapshot = storage.consumeDirtySnapshot()
	require.Equal(t, uint64(50), snapshot.Checkpoint.TimeTick)
	require.Equal(t, int64(50), messageIDIntForRecoveryTest(snapshot.Checkpoint.MessageID))
	require.Greater(t, snapshot.LogicalEndOffset, firstOffset)
	summary.ObserveMessage(context.Background(), newRecoveryTestDeleteMessage(t, "test-vchannel", 200))
	summary.RequestFlushThrough(200)
	require.Equal(t, uint64(200), summary.LastAcked())
	snapshot = storage.consumeDirtySnapshot()
	require.Equal(t, uint64(100), snapshot.Checkpoint.TimeTick)
	require.Equal(t, int64(99), messageIDIntForRecoveryTest(snapshot.Checkpoint.MessageID))
}

// TestConsumeDirtySnapshotIgnoresSummaryWhenNoRecordStaged verifies the merge
// is a no-op when the summary has no confirmation frontier (nothing observed).
func TestConsumeDirtySnapshotWaitsForUnobservedSummary(t *testing.T) {
	rs := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  10,
		Magic:     utility.RecoveryMagicRecoveryStorageV2,
	})
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	store := walsummary.NewStore(cm, "test-pchannel-summary", 1)
	summary := walsummary.NewManager(walsummary.ManagerConfig{
		PChannel:          "test-pchannel-summary",
		Term:              1,
		Store:             store,
		Runtime:           moduleapi.Runtime{},
		FlushMaxBytes:     1 << 20,
		MaxRetentionBytes: 1 << 30,
	})
	require.NoError(t, summary.Restore(context.Background()))
	rs.summaryManager = summary
	assert.Zero(t, summary.LastAcked())

	msg := newAckTestTimeTickMessage(t, 100, 99)
	rs.ackTracker.Track(msg).Release()
	snapshot := rs.consumeDirtySnapshot()
	require.Nil(t, snapshot, "unobserved Summary cannot confirm a tracked message")
	summary.ObserveMessage(context.Background(), msg)
	snapshot = rs.consumeDirtySnapshot()
	require.NotNil(t, snapshot)
	require.Equal(t, uint64(100), snapshot.Checkpoint.TimeTick)
	require.Equal(t, int64(99), messageIDIntForRecoveryTest(snapshot.Checkpoint.MessageID))
}

func messageIDIntForRecoveryTest(id message.MessageID) int64 {
	v, err := strconv.ParseInt(id.Marshal(), 10, 64)
	if err != nil {
		panic(err)
	}
	return v
}

// Equal safe message IDs must not hide an unpersisted summary TimeTick.
func TestConsumeDirtySnapshotCapsSummaryWithEqualMessageID(t *testing.T) {
	rs := newTestRecoveryStorage(t, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10,
		Magic: utility.RecoveryMagicRecoveryStorageV2,
	})
	rs.channel.Term = 7
	rs.summaryManager = newSummaryManagerWithStagedDelete(t, "test-vchannel", 50)
	rs.ackTracker.Track(newAckTestTimeTickMessage(t, 49, 50)).Release()
	_, expectedOffset := rs.ackTracker.Completed()
	owner := rs.ackTracker.Track(newAckTestTimeTickMessage(t, 100, 50))
	owner.Release()
	snapshot := rs.consumeDirtySnapshot()
	require.NotNil(t, snapshot)
	assert.Equal(t, uint64(49), snapshot.Checkpoint.TimeTick)
	assert.Equal(t, int64(7), snapshot.Checkpoint.Term)
	assert.Equal(t, expectedOffset, snapshot.LogicalEndOffset,
		"a later tracker byte offset must not be published with the capped checkpoint")
}

func TestRecoverRecoveryStorageContinuesRetainedStream(t *testing.T) {
	resource.InitForTest(t)
	scheduler := nodescheduler.New(4)
	defer scheduler.Close()
	stream := &blockingRecoveryStream{ch: make(chan message.ImmutableMessage), closed: make(chan struct{})}
	close(stream.ch)
	expectedSnapshot := &RecoverySnapshot{}
	metaMock := mockey.Mock((*recoveryStorageImpl).recoverRecoveryInfoFromMeta).Return(nil).Build()
	defer metaMock.UnPatch()
	startupMock := mockey.Mock((*recoveryStorageImpl).runBoundedRecovery).To(func(
		storage *recoveryStorageImpl, _ context.Context, _ RecoveryStreamBuilder, _ message.ImmutableMessage,
	) (*RecoverySnapshot, error) {
		storage.recoveryStream = stream
		return expectedSnapshot, nil
	}).Build()
	defer startupMock.UnPatch()

	storage, snapshot, err := RecoverRecoveryStorage(context.Background(), &recordingRecoveryStreamBuilder{},
		&utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 1}, nil,
		WithNodeScheduler(scheduler))
	require.NoError(t, err)
	require.Same(t, expectedSnapshot, snapshot)
	defer storage.Close()
	// The startup stream is already at EOF. Continuing it must promptly close
	// that same stream, instead of building another reader for live observation.
	select {
	case <-stream.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("live observation did not continue the retained startup stream")
	}
}

func TestRecoveryRejectsUnknownCreateSegmentStorageVersion(t *testing.T) {
	resource.InitForTest(t)
	checkpoint := walimplstest.NewTestMessageID(1)
	rs := newTestRecoveryStorage(t, &utility.WALCheckpoint{MessageID: checkpoint, TimeTick: 1})
	defer rs.metrics.Close()
	defer rs.taskScheduler.Close()
	stream := &blockingRecoveryStream{ch: make(chan message.ImmutableMessage, 1), closed: make(chan struct{})}
	stream.ch <- message.NewCreateSegmentMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.CreateSegmentMessageHeader{SegmentId: 42, StorageVersion: 4}).
		WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithTimeTick(2).
		WithLastConfirmed(checkpoint).IntoImmutableMessage(walimplstest.NewTestMessageID(2))
	close(stream.ch)
	snapshot, err := rs.runBoundedRecovery(t.Context(), &recordingRecoveryStreamBuilder{stream: stream}, newAckTestTimeTickMessage(t, 3, 3))
	require.Nil(t, snapshot)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
}
