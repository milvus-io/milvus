package broadcaster

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	catalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestAckWaitsForCallbackWithoutHoldingTaskOrManagerLock(t *testing.T) {
	register := prepareTestAckOnce(t)
	paramtable.Init()

	meta := catalog.NewCataLog(nil)
	patch := mockey.Mock(mockey.GetMethod(meta, "SaveBroadcastTask")).Return(nil).Build()
	t.Cleanup(func() { patch.UnPatch() })
	resource.InitForTest(resource.OptStreamingCatalog(meta))

	metrics := newBroadcasterMetrics()
	ackScheduler := newAckCallbackScheduler(mlog.With())
	task := newBroadcastTaskFromProto(createCommitImportBroadcastTask(100, []string{"v1", "v2"}), metrics, ackScheduler)
	task.SetLogger(mlog.With())

	managerCtx, managerCancel := context.WithCancel(context.Background())
	defer managerCancel()
	bm := &broadcastTaskManager{
		lifetime: typeutil.NewLifetime(),
		ctx:      managerCtx,
		cancel:   managerCancel,
		mu:       &sync.Mutex{},
		tasks:    map[uint64]*broadcastTask{100: task},
	}
	bm.SetLogger(mlog.With())

	ackMsg := newCommitImportAckMessage(100, "v1")
	ackDone := make(chan error, 2)
	go func() { ackDone <- bm.Ack(context.Background(), ackMsg, nil) }()
	go func() { ackDone <- bm.Ack(context.Background(), ackMsg, nil) }()
	requireNoResult(t, ackDone, 50*time.Millisecond, "ack should wait for callback registration")

	stateDone := make(chan streamingpb.BroadcastTaskState, 1)
	go func() { stateDone <- task.State() }()
	select {
	case state := <-stateDone:
		require.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, state)
	case <-time.After(time.Second):
		t.Fatal("task lock is held while waiting for ack-once callback")
	}

	lookupDone := make(chan bool, 1)
	go func() {
		_, ok := bm.getBroadcastTaskByID(100)
		lookupDone <- ok
	}()
	select {
	case ok := <-lookupDone:
		require.True(t, ok)
	case <-time.After(time.Second):
		t.Fatal("manager lock is held while waiting for ack-once callback")
	}

	var callbackCalls atomic.Int32
	callbackVChannels := make(chan string, 2)
	register(func(ctx context.Context, result message.AckResultCommitImportMessageV2) error {
		callbackCalls.Add(1)
		callbackVChannels <- result.Message.VChannel()
		return nil
	})

	for range 2 {
		select {
		case err := <-ackDone:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("ack did not resume after callback registration")
		}
	}
	require.Equal(t, int32(1), callbackCalls.Load(), "duplicate ACK must invoke ack-once callback once")
	require.Equal(t, "v1", <-callbackVChannels)
	task.mu.Lock()
	vchannelIdx := findIdxOfVChannel("v1", task.header().VChannels)
	acked := task.task.AckedVchannelBitmap[vchannelIdx]
	task.mu.Unlock()
	require.Equal(t, byte(1), acked)
}

func TestGetOrCreateDoesNotHoldManagerLockWhileInspectingTask(t *testing.T) {
	paramtable.Init()
	metrics := newBroadcasterMetrics()
	ackScheduler := newAckCallbackScheduler(mlog.With())
	task := newBroadcastTaskFromProto(createCommitImportBroadcastTask(101, []string{"v1"}), metrics, ackScheduler)
	task.SetLogger(mlog.With())
	bm := &broadcastTaskManager{
		mu:    &sync.Mutex{},
		tasks: map[uint64]*broadcastTask{101: task},
	}
	bm.SetLogger(mlog.With())
	ackMsg := newCommitImportAckMessage(101, "v1")

	var original func(*broadcastTask) streamingpb.BroadcastTaskState
	var stateCalls int
	var managerUnlocked bool
	patch := mockey.Mock((*broadcastTask).State).Origin(&original).To(func(b *broadcastTask) streamingpb.BroadcastTaskState {
		stateCalls++
		// Probe at the actual task-lock boundary, without relying on goroutine
		// scheduling. The original State still acquires the real task lock.
		managerUnlocked = bm.mu.TryLock()
		if managerUnlocked {
			bm.mu.Unlock()
		}
		return original(b)
	}).Build()
	defer patch.UnPatch()

	got, ok := bm.getOrCreateBroadcastTask(ackMsg)
	require.Equal(t, 1, stateCalls, "must inspect the existing task")
	require.True(t, managerUnlocked, "getOrCreate held bm.mu when acquiring task.mu")
	require.True(t, ok)
	require.Same(t, task, got)
}

func TestPendingSchemaScanSkipsLockedUnrelatedTask(t *testing.T) {
	paramtable.Init()
	metrics := newBroadcasterMetrics()
	ackScheduler := newAckCallbackScheduler(mlog.With())

	dropTask := newBroadcastTaskFromProto(createCommitImportBroadcastTask(102, []string{"v1"}), metrics, ackScheduler)
	createMsg := message.NewCreateCollectionMessageBuilderV1().
		WithHeader(&message.CreateCollectionMessageHeader{CollectionId: 10}).
		WithBody(&msgpb.CreateCollectionRequest{
			CollectionSchema: &schemapb.CollectionSchema{FileResourceIds: []int64{11, 12}},
		}).
		WithBroadcast([]string{"v1"}).
		MustBuildBroadcast().
		WithBroadcastID(103)
	createProto := createNewWaitAckBroadcastTaskFromMessage(
		createMsg,
		streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING,
		[]byte{0},
	)
	createTask := newBroadcastTaskFromProto(createProto, metrics, ackScheduler)

	bm := &broadcastTaskManager{
		mu: &sync.Mutex{},
		tasks: map[uint64]*broadcastTask{
			102: dropTask,
			103: createTask,
		},
	}

	dropTask.mu.Lock()
	scanDone := make(chan map[int64][]int64, 1)
	go func() { scanDone <- bm.GetPendingSchemaFileResources() }()
	select {
	case resources := <-scanDone:
		require.ElementsMatch(t, []int64{11, 12}, resources[10])
	case <-time.After(time.Second):
		dropTask.mu.Unlock()
		t.Fatal("schema recovery scan waited on an unrelated DropCollection task")
	}
	dropTask.mu.Unlock()
}

func TestFastAckResolvesCallbackOutsideTaskLock(t *testing.T) {
	register := prepareTestAckOnce(t)
	paramtable.Init()

	meta := catalog.NewCataLog(nil)
	patch := mockey.Mock(mockey.GetMethod(meta, "SaveBroadcastTask")).Return(nil).Build()
	t.Cleanup(func() { patch.UnPatch() })
	resource.InitForTest(resource.OptStreamingCatalog(meta))

	metrics := newBroadcasterMetrics()
	ackScheduler := newAckCallbackScheduler(mlog.With())
	commitMsg := message.NewCommitImportMessageBuilderV2().
		WithHeader(&message.CommitImportMessageHeader{CollectionId: 10}).
		WithBody(&message.CommitImportMessageBody{}).
		WithBroadcast([]string{"v1"}, message.OptBuildBroadcastAckMode(message.BroadcastAckModeNone)).
		MustBuildBroadcast().
		WithBroadcastID(104)
	task := newBroadcastTaskFromBroadcastMessage(commitMsg, metrics, ackScheduler)
	task.SetLogger(mlog.With())

	result := map[string]*types.AppendResult{
		"v1": {
			MessageID:              walimplstest.NewTestMessageID(1),
			LastConfirmedMessageID: walimplstest.NewTestMessageID(2),
			TimeTick:               100,
		},
	}
	fastAckDone := make(chan error, 1)
	go func() { fastAckDone <- task.FastAck(context.Background(), result) }()
	requireNoResult(t, fastAckDone, 50*time.Millisecond, "FastAck should wait for callback registration")

	stateDone := make(chan streamingpb.BroadcastTaskState, 1)
	go func() { stateDone <- task.State() }()
	select {
	case <-stateDone:
	case <-time.After(time.Second):
		t.Fatal("FastAck held task.mu while waiting for callback registration")
	}

	var callbackCalls atomic.Int32
	register(func(ctx context.Context, result message.AckResultCommitImportMessageV2) error {
		callbackCalls.Add(1)
		return nil
	})
	select {
	case err := <-fastAckDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("FastAck did not resume after callback registration")
	}
	require.Equal(t, int32(1), callbackCalls.Load())
}

func TestFastAckWithAckSyncUpDoesNotWaitForCallback(t *testing.T) {
	prepareTestAckOnce(t)
	paramtable.Init()

	for _, mode := range []message.BroadcastAckMode{message.BroadcastAckModeSyncUp, message.BroadcastAckModeBarrier} {
		t.Run(mode.String(), func(t *testing.T) {
			metrics := newBroadcasterMetrics()
			ackScheduler := newAckCallbackScheduler(mlog.With())
			dropMsg := message.NewCommitImportMessageBuilderV2().
				WithHeader(&message.CommitImportMessageHeader{}).
				WithBody(&message.CommitImportMessageBody{}).
				WithBroadcast([]string{"v1"}, message.OptBuildBroadcastAckMode(mode)).
				MustBuildBroadcast().
				WithBroadcastID(105)
			task := newBroadcastTaskFromBroadcastMessage(dropMsg, metrics, ackScheduler)

			done := make(chan error, 1)
			go func() { done <- task.FastAck(context.Background(), nil) }()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(time.Second):
				t.Fatal("FastAck waited for an ack-once callback it must not use")
			}
		})
	}
}

func TestAckOnceCallbackFailureRemainsRetryable(t *testing.T) {
	register := prepareTestAckOnce(t)
	paramtable.Init()

	meta := catalog.NewCataLog(nil)
	patch := mockey.Mock(mockey.GetMethod(meta, "SaveBroadcastTask")).Return(nil).Build()
	t.Cleanup(func() { patch.UnPatch() })
	resource.InitForTest(resource.OptStreamingCatalog(meta))

	var callbackCalls atomic.Int32
	register(func(ctx context.Context, result message.AckResultCommitImportMessageV2) error {
		if callbackCalls.Add(1) == 1 {
			return errors.New("injected callback failure")
		}
		return nil
	})

	metrics := newBroadcasterMetrics()
	ackScheduler := newAckCallbackScheduler(mlog.With())
	task := newBroadcastTaskFromProto(createCommitImportBroadcastTask(106, []string{"v1"}), metrics, ackScheduler)
	task.SetLogger(mlog.With())
	ackMsg := newCommitImportAckMessage(106, "v1")

	err := task.Ack(context.Background(), ackMsg, nil)
	require.EqualError(t, err, "injected callback failure")
	require.NoError(t, task.Ack(context.Background(), ackMsg, nil))
	require.Equal(t, int32(2), callbackCalls.Load())
}

func TestCloseCancelsAckWaitingForCallbackRegistration(t *testing.T) {
	prepareTestAckOnce(t)
	paramtable.Init()

	logger := mlog.With()
	metrics := newBroadcasterMetrics()
	ackScheduler := newAckCallbackScheduler(logger)
	broadcastScheduler := newBroadcasterScheduler(nil, logger)
	task := newBroadcastTaskFromProto(createCommitImportBroadcastTask(107, []string{"v1", "v2"}), metrics, ackScheduler)
	task.SetLogger(logger)

	managerCtx, managerCancel := context.WithCancel(context.Background())
	bm := &broadcastTaskManager{
		lifetime:           typeutil.NewLifetime(),
		ctx:                managerCtx,
		cancel:             managerCancel,
		mu:                 &sync.Mutex{},
		tasks:              map[uint64]*broadcastTask{107: task},
		broadcastScheduler: broadcastScheduler,
		ackScheduler:       ackScheduler,
	}
	bm.SetLogger(logger)
	ackScheduler.bm = bm
	ackScheduler.Initialize(nil, nil, bm)

	ackDone := make(chan error, 1)
	go func() {
		ackDone <- bm.Ack(context.WithoutCancel(context.Background()), newCommitImportAckMessage(107, "v1"), nil)
	}()
	requireNoResult(t, ackDone, 50*time.Millisecond, "ack should be waiting before Close")

	closeDone := make(chan struct{})
	go func() {
		bm.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("broadcaster Close hung behind an unresolved ack-once callback")
	}
	select {
	case err := <-ackDone:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("in-flight ACK was not canceled by broadcaster Close")
	}
}

func newCommitImportAckMessage(broadcastID uint64, vchannel string) message.ImmutableMessage {
	return message.NewCommitImportMessageBuilderV2().
		WithHeader(&message.CommitImportMessageHeader{}).
		WithBody(&message.CommitImportMessageBody{}).
		WithBroadcast([]string{vchannel}).
		MustBuildBroadcast().
		WithBroadcastID(broadcastID).
		SplitIntoMutableMessage()[0].
		WithTimeTick(100).
		WithLastConfirmed(walimplstest.NewTestMessageID(1)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(2))
}

func requireNoResult[T any](t *testing.T, ch <-chan T, wait time.Duration, message string) {
	t.Helper()
	select {
	case <-ch:
		t.Fatal(message)
	case <-time.After(wait):
	}
}

func createCommitImportBroadcastTask(id uint64, vchannels []string) *streamingpb.BroadcastTask {
	msg := message.NewCommitImportMessageBuilderV2().WithHeader(&message.CommitImportMessageHeader{}).WithBody(&message.CommitImportMessageBody{}).WithBroadcast(vchannels).MustBuildBroadcast().WithBroadcastID(id)
	return &streamingpb.BroadcastTask{Message: msg.IntoMessageProto(), State: streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, AckedVchannelBitmap: make([]byte, len(vchannels))}
}

func TestRemoveBroadcastTaskDoesNotAcquireTaskLock(t *testing.T) {
	paramtable.Init()
	task := newBroadcastTaskFromProto(createCommitImportBroadcastTask(108, []string{"v1"}), newBroadcasterMetrics(), nil)
	bm := &broadcastTaskManager{
		mu:               &sync.Mutex{},
		tasks:            map[uint64]*broadcastTask{108: task},
		idempotencyIndex: newIdempotencyIndex(),
	}
	task.mu.Lock()
	defer task.mu.Unlock()
	done := make(chan struct{})
	go func() {
		bm.removeBroadcastTask(108)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("task removal acquired task lock while holding manager lock")
	}
	require.Empty(t, bm.tasks)
}

func TestCloseCancelsBroadcastWaitingForDuplicateOwner(t *testing.T) {
	paramtable.Init()
	logger := mlog.With()
	ackScheduler := newAckCallbackScheduler(logger)
	managerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ownerMsg := newImportMsgWithKey("pending-owner").WithBroadcastID(109)
	task := newBroadcastTaskFromBroadcastMessage(ownerMsg, newBroadcasterMetrics(), ackScheduler)
	bm := &broadcastTaskManager{
		ctx: managerCtx, cancel: cancel, lifetime: typeutil.NewLifetime(), mu: &sync.Mutex{},
		tasks: map[uint64]*broadcastTask{109: task}, idempotencyIndex: newIdempotencyIndex(),
		broadcastScheduler: newBroadcasterScheduler(nil, logger), ackScheduler: ackScheduler,
	}
	bm.SetLogger(logger)
	bm.idempotencyIndex.Add(task.IdempotencyScope(), 109)
	ackScheduler.Initialize(nil, nil, bm)
	broadcastDone := make(chan error, 1)
	go func() {
		_, err := bm.broadcast(context.Background(), newImportMsgWithKey("pending-owner"), 110, &lockGuards{})
		broadcastDone <- err
	}()
	requireNoResult(t, broadcastDone, 50*time.Millisecond, "duplicate waits for its pending owner")
	closeDone := make(chan struct{})
	go func() { bm.Close(); close(closeDone) }()
	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Close waited for a broadcast whose wait was not canceled")
	}
	err := <-broadcastDone
	require.Error(t, err)
	require.True(t, status.AsStreamingError(err).IsOnShutdown())
	require.False(t, IsBroadcastTaskNotCreated(err))
}

func TestForcePromoteFindsMissingLegsAfterIndividualAcks(t *testing.T) {
	paramtable.Init()
	const ctrl = "p0_vcchan"
	channels := []string{ctrl, "p1_10v0", "p2_10v1", "p3_10v2"}
	msg := message.NewSwitchShardSplitMessageBuilderV2().
		WithHeader(&message.SwitchShardSplitMessageHeader{
			CollectionId: 10, SplitTaskId: 5, SwitchTimeTick: 25,
			SourceVchannel: channels[1], TargetVchannels: channels[2:],
		}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		WithBroadcast(channels).
		MustBuildBroadcast().WithBroadcastID(7)
	ack := func(vc string) message.ImmutableMessage {
		for _, leg := range msg.SplitIntoMutableMessage() {
			if leg.VChannel() == vc {
				mid := walimplstest.NewTestMessageID(1)
				return leg.WithTimeTick(25).WithLastConfirmed(mid).IntoImmutableMessage(mid)
			}
		}
		t.Fatalf("missing leg %s", vc)
		return nil
	}
	task := newBroadcastTaskFromImmutableMessage(ack(channels[2]), newBroadcasterMetrics(), newAckCallbackScheduler(mlog.With()))
	bm := &broadcastTaskManager{mu: &sync.Mutex{}, tasks: map[uint64]*broadcastTask{7: task}}
	task.copyAndSetAckedCheckpoints(ackedMessage{msg: ack(channels[2])})
	require.False(t, task.isControlChannelAcked())
	task.copyAndSetAckedCheckpoints(ackedMessage{msg: ack(ctrl)})
	require.True(t, task.isControlChannelAcked())
	require.Equal(t, []*broadcastTask{task}, bm.getIncompleteBroadcastTasks())
	var pending []string
	for _, leg := range task.PendingBroadcastMessages() {
		pending = append(pending, leg.VChannel())
	}
	require.ElementsMatch(t, []string{channels[1], channels[3]}, pending)
	task.copyAndSetAckedCheckpoints(ackedMessage{msg: ack(channels[1])}, ackedMessage{msg: ack(channels[3])})
	require.Empty(t, task.PendingBroadcastMessages())
	task.task.State = streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE
	require.Empty(t, bm.getIncompleteBroadcastTasks())
}
