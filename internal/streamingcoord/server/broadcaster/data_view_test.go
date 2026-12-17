package broadcaster

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type testViewProvider struct {
	next, exact, released int64
	failExact             bool
	refreshed, restored   []int64
}

type testDataViewRef struct {
	qviews.DataViewRef
	source  *testViewProvider
	version *viewpb.DataVersion
}

func (r *testDataViewRef) Version() *viewpb.DataVersion { return proto.CloneOf(r.version) }
func (r *testDataViewRef) DataView() *viewpb.DataViewOfCollection {
	return &viewpb.DataViewOfCollection{DataVersion: r.Version()}
}
func (r *testDataViewRef) Deref() { r.source.released++ }

func (a *testViewProvider) source() DataViewSource {
	return DataViewSource{Pin: func(ctx context.Context, _ message.MessageTypeWithVersion, id int64, v *viewpb.DataVersion) (qviews.DataViewRef, error) {
		if v != nil {
			return a.Get(ctx, id, v)
		}
		a.refreshed = append(a.refreshed, id)
		a.next++
		return &testDataViewRef{source: a, version: &viewpb.DataVersion{CompactVersion: a.next}}, nil
	}}
}

func (a *testViewProvider) Get(_ context.Context, id int64, v *viewpb.DataVersion) (qviews.DataViewRef, error) {
	if a.failExact {
		return nil, nil
	}
	a.restored = append(a.restored, id)
	a.exact = v.CompactVersion
	return &testDataViewRef{source: a, version: proto.CloneOf(v)}, nil
}

func TestDataViewSourceAckRecovery(t *testing.T) {
	for _, msg := range []message.BroadcastMutableMessage{
		message.NewCreateIndexMessageBuilderV2().WithHeader(&message.CreateIndexMessageHeader{CollectionId: 7}).WithBody(&message.CreateIndexMessageBody{}).WithBroadcast([]string{"p_7v0", "x_vcchan"}, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast().WithBroadcastID(42),
		message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 7, SnapshotId: 42}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"p_7v0", "x_vcchan"}, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast().WithBroadcastID(42),
	} {
		t.Run(msg.MessageType().String(), func(t *testing.T) {
			testDataViewSourceAckRecovery(t, msg)
		})
	}
}

func testDataViewSourceAckRecovery(t *testing.T, msg message.BroadcastMutableMessage) {
	paramtable.Init()
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	scheduler := newAckCallbackScheduler(mlog.With())
	task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), scheduler)
	task.SetLogger(mlog.With())
	source := &testViewProvider{}
	idx := findIdxOfVChannel("p_7v0", msg.BroadcastHeader().VChannels)
	id := schemaTestAck(msg, "p_7v0", 100).MessageID()
	ack := msg.SplitIntoMutableMessage()[idx].WithTimeTick(100).WithLastConfirmed(id).IntoImmutableMessage(id)
	require.ErrorIs(t, task.Ack(t.Context(), ack), merr.ErrServiceNotReady)
	src := source.source()
	require.NoError(t, task.attachDataViews(t.Context(), &src))
	var durable *streamingpb.BroadcastTask
	saveErr := error(merr.ErrServiceUnavailable)
	patch := mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ *schemaTestCatalog, _ context.Context, _ uint64, row *streamingpb.BroadcastTask) error {
		durable = proto.CloneOf(row)
		return saveErr
	}).Build()
	defer patch.UnPatch()
	require.ErrorIs(t, task.Ack(t.Context(), ack), saveErr)
	require.Zero(t, source.released)
	checkpoint := durable.AckedCheckpoints[findIdxOfVChannel("p_7v0", msg.BroadcastHeader().VChannels)]
	require.EqualValues(t, 1, checkpoint.GetAckDataVersion().GetCompactVersion())
	saveErr = nil
	require.NoError(t, task.Ack(t.Context(), ack))
	require.EqualValues(t, 1, source.next, "uncertain save must not resample Latest")
	require.Len(t, task.dataViewRefs, 1)
	// Recover only the persisted task. A missing exact version blocks startup;
	// successful recovery neither reruns the callback nor samples Latest.
	recovered := newBroadcastTaskFromProto(durable, newBroadcasterMetrics(), scheduler)
	recovered.SetLogger(mlog.With())
	restarted := &testViewProvider{failExact: true}
	manager := &broadcastTaskManager{lifetime: typeutil.NewLifetime(), ctx: t.Context(), mu: &sync.Mutex{}, tasks: map[uint64]*broadcastTask{42: recovered}}
	require.ErrorIs(t, manager.AttachDataViews(t.Context(), restarted.source()), merr.ErrDataIntegrity)
	restarted.failExact = false
	require.NoError(t, manager.AttachDataViews(t.Context(), restarted.source()))
	require.EqualValues(t, 1, restarted.exact)
	require.NoError(t, recovered.Ack(t.Context(), schemaTestAck(msg, "x_vcchan", 101)))
	_, results := recovered.BroadcastResult()
	require.EqualValues(t, 1, results["p_7v0"].AckDataVersion.CompactVersion)
	results["p_7v0"].AckDataVersion.CompactVersion++
	_, again := recovered.BroadcastResult()
	require.EqualValues(t, 1, again["p_7v0"].AckDataVersion.GetCompactVersion())
	require.Nil(t, results["x_vcchan"].AckDataVersion)
	require.Zero(t, restarted.next)
	saveErr = merr.ErrServiceUnavailable
	require.ErrorIs(t, recovered.MarkAckCallbackDone(t.Context()), saveErr)
	require.Zero(t, restarted.released)
	saveErr = nil
	require.NoError(t, recovered.MarkAckCallbackDone(t.Context()))
	require.NoError(t, recovered.MarkAckCallbackDone(t.Context()))
	require.EqualValues(t, 1, restarted.released)
	require.NoError(t, recovered.attachDataViews(t.Context(), &src))
	// Replication preserves the source payload while rewriting the local shard and cut.
	transport := message.MustNewReplicateMessage("primary", ack.IntoImmutableMessageProto())
	transport.OverwriteReplicateVChannel("peer_7v0", []string{"peer_7v0", "peer_vcchan"})
	local := transport.WithTimeTick(500).WithLastConfirmed(id).IntoImmutableMessage(id)
	peerMessage := local.IntoBroadcastMutableMessage()
	require.Equal(t, msg.Payload(), peerMessage.Payload())
	if msg.MessageType() == message.MessageTypeCreateSnapshot {
		require.EqualValues(t, 7, message.MustAsBroadcastCreateSnapshotMessageV2(peerMessage).Header().CollectionId)
	} else {
		require.EqualValues(t, 7, message.MustAsBroadcastCreateIndexMessageV2(peerMessage).Header().CollectionId)
	}
	require.EqualValues(t, 100, local.ReplicateHeader().TimeTick)
	replica := newBroadcastTaskFromBroadcastMessage(peerMessage, newBroadcasterMetrics(), scheduler)
	replica.SetLogger(mlog.With())
	peer := &testViewProvider{next: 20}
	peerSrc := peer.source()
	require.NoError(t, replica.attachDataViews(t.Context(), &peerSrc))
	require.ErrorIs(t, replica.prepareAckOnce(t.Context(), func(context.Context, message.ImmutableMessage) error {
		return merr.ErrServiceUnavailable
	}, local), merr.ErrServiceUnavailable)
	require.EqualValues(t, 1, peer.released, "failed preparation must release its tentative ref")
	require.NoError(t, replica.Ack(t.Context(), local))
	remote := durable.AckedCheckpoints[findIdxOfVChannel("peer_7v0", peerMessage.BroadcastHeader().VChannels)]
	require.EqualValues(t, 500, remote.TimeTick)
	require.EqualValues(t, 22, remote.AckDataVersion.CompactVersion)
	require.NoError(t, replica.MarkAckCallbackDone(t.Context()))
	require.EqualValues(t, 2, peer.released)
	require.NoError(t, task.MarkAckCallbackDone(t.Context()))
	require.EqualValues(t, 1, source.released)
}

func TestDataViewRefHeldUntilDurableTombstone(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	msg := message.NewCreateIndexMessageBuilderV2().
		WithHeader(&message.CreateIndexMessageHeader{CollectionId: 7}).
		WithBody(&message.CreateIndexMessageBody{}).
		WithBroadcast([]string{"p_7v0"}, message.OptBuildBroadcastAckBarrier()).
		MustBuildBroadcast().WithBroadcastID(42)
	scheduler := newAckCallbackScheduler(mlog.With())
	defer scheduler.notifier.Cancel()
	task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), scheduler)
	task.SetLogger(mlog.With())
	provider := &testViewProvider{}
	ref := &testDataViewRef{source: provider}
	task.holdDataViewRef("p_7v0", ref)
	saveErr := context.DeadlineExceeded
	save := mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ context.Context, _ uint64, row *streamingpb.BroadcastTask) error {
		require.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, row.State)
		require.Zero(t, provider.released)
		return saveErr
	}).Build()
	defer save.UnPatch()

	require.ErrorIs(t, task.MarkAckCallbackDone(t.Context()), saveErr)
	require.Same(t, ref, task.dataViewRefs["p_7v0"])
	require.Zero(t, provider.released)
	saveErr = nil
	require.NoError(t, task.MarkAckCallbackDone(t.Context()))
	require.Equal(t, 2, save.Times())
	require.Empty(t, task.dataViewRefs)
	require.EqualValues(t, 1, provider.released)
}

func TestDataViewRefAckAllRetries(t *testing.T) {
	for _, msg := range []message.BroadcastMutableMessage{
		message.NewCreateIndexMessageBuilderV2().
			WithHeader(&message.CreateIndexMessageHeader{CollectionId: 7}).
			WithBody(&message.CreateIndexMessageBody{}).
			WithBroadcast([]string{"p_7v0", "q_7v1", "x_vcchan"}, message.OptBuildBroadcastAckBarrier()).
			MustBuildBroadcast().WithBroadcastID(42),
		message.NewCreateSnapshotMessageBuilderV2().
			WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 7, SnapshotId: 42}).
			WithBody(&message.CreateSnapshotMessageBody{}).
			WithBroadcast([]string{"p_7v0", "q_7v1", "x_vcchan"}, message.OptBuildBroadcastAckBarrier()).
			MustBuildBroadcast().WithBroadcastID(42),
	} {
		t.Run(msg.MessageType().String(), func(t *testing.T) {
			testDataViewRefAckAllRetries(t, msg)
		})
	}
}

func testDataViewRefAckAllRetries(t *testing.T, msg message.BroadcastMutableMessage) {
	paramtable.Init()
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	scheduler := newAckCallbackScheduler(mlog.With())
	defer scheduler.notifier.Cancel()
	task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), scheduler)
	task.SetLogger(mlog.With())
	provider := &testViewProvider{failExact: true}
	source := provider.source()
	require.NoError(t, task.attachDataViews(t.Context(), &source))
	key := message.NewExclusiveCollectionNameResourceKey("db", "collection")
	admission := newResourceKeyLocker()
	task.WithResourceKeyLockGuards(admission.Lock(key))
	saves := 0
	defer mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ context.Context, _ uint64, row *streamingpb.BroadcastTask) error {
		if row.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE {
			require.Zero(t, provider.released)
			_, err := admission.FastLock(key)
			require.ErrorIs(t, err, errFastLockFailed)
			select {
			case <-task.done:
				t.Fatal("completion reported before durable TOMBSTONE")
			default:
			}
			saves++
			if saves == 1 {
				return context.DeadlineExceeded
			}
		}
		return nil
	}).Build().UnPatch()
	for _, ch := range []string{"p_7v0", "x_vcchan", "q_7v1"} {
		require.NoError(t, task.Ack(t.Context(), schemaTestAck(msg, ch, 100)))
	}
	attempts := 0
	callback := func(_ context.Context, results map[string]*message.AppendResult) error {
		attempts++
		require.Zero(t, provider.released)
		require.Nil(t, results["x_vcchan"].DataView)
		for i, ch := range []string{"p_7v0", "q_7v1"} {
			ack := results[ch]
			require.EqualValues(t, i+1, ack.AckDataVersion.CompactVersion)
			require.True(t, proto.Equal(ack.AckDataVersion, ack.DataView().DataVersion))
		}
		if attempts == 1 {
			return merr.ErrServiceUnavailable
		}
		return nil
	}
	registry.RegisterCreateIndexV2AckCallback(func(ctx context.Context, r message.BroadcastResultCreateIndexMessageV2) error {
		return callback(ctx, r.Results)
	})
	registry.RegisterCreateSnapshotV2AckCallback(func(ctx context.Context, r message.BroadcastResultCreateSnapshotMessageV2) error {
		return callback(ctx, r.Results)
	})
	require.NoError(t, scheduler.executeAckCallback(task, scheduler.rkLocker.Lock()))
	require.Equal(t, 2, attempts)
	require.Equal(t, 2, saves)
	select {
	case <-task.done:
	default:
		t.Fatal("completion missing after durable TOMBSTONE")
	}
	guards, err := admission.FastLock(key)
	require.NoError(t, err)
	guards.Unlock()
	require.EqualValues(t, 2, provider.next)
	require.EqualValues(t, 2, provider.released)
	require.Empty(t, task.dataViewRefs)
}

func TestDataViewRefRecoveryWaitsForAttachAndReleasesOnClose(t *testing.T) {
	for _, msg := range []message.BroadcastMutableMessage{
		message.NewCreateIndexMessageBuilderV2().
			WithHeader(&message.CreateIndexMessageHeader{CollectionId: 7}).
			WithBody(&message.CreateIndexMessageBody{}).
			WithBroadcast([]string{"p_7v0"}, message.OptBuildBroadcastAckBarrier()).
			MustBuildBroadcast().WithBroadcastID(42),
		message.NewCreateSnapshotMessageBuilderV2().
			WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 7, SnapshotId: 42}).
			WithBody(&message.CreateSnapshotMessageBody{}).
			WithBroadcast([]string{"p_7v0"}, message.OptBuildBroadcastAckBarrier()).
			MustBuildBroadcast().WithBroadcastID(42),
	} {
		t.Run(msg.MessageType().String(), func(t *testing.T) {
			testDataViewRefRecoveryWaitsForAttachAndReleasesOnClose(t, msg)
		})
	}
}

func testDataViewRefRecoveryWaitsForAttachAndReleasesOnClose(t *testing.T, msg message.BroadcastMutableMessage) {
	paramtable.Init()
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	id := schemaTestAck(msg, "p_7v0", 100).MessageID().IntoProto()
	row := &streamingpb.BroadcastTask{
		Message: msg.IntoMessageProto(), State: streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED,
		AckedCheckpoints:    []*streamingpb.AckedCheckpoint{{MessageId: id, LastConfirmedMessageId: id, TimeTick: 100, AckDataVersion: &viewpb.DataVersion{CompactVersion: 8}}},
		AckedVchannelBitmap: []byte{1},
	}
	seen := make(chan int64, 1)
	callback := func(ctx context.Context, results map[string]*message.AppendResult) error {
		var version int64
		if read := results["p_7v0"].DataView; read != nil {
			version = read().DataVersion.CompactVersion
		}
		seen <- version
		<-ctx.Done()
		return ctx.Err()
	}
	registry.RegisterCreateIndexV2AckCallback(func(ctx context.Context, r message.BroadcastResultCreateIndexMessageV2) error {
		return callback(ctx, r.Results)
	})
	registry.RegisterCreateSnapshotV2AckCallback(func(ctx context.Context, r message.BroadcastResultCreateSnapshotMessageV2) error {
		return callback(ctx, r.Results)
	})
	bm := newBroadcastTaskManager([]*streamingpb.BroadcastTask{row})
	closeBM := sync.OnceFunc(bm.Close)
	defer closeBM()
	task := bm.tasks[42]
	select {
	case <-task.allAcked:
		t.Fatal("callback became ready before ref recovery")
	default:
	}
	provider := &testViewProvider{}
	require.NoError(t, bm.AttachDataViews(t.Context(), provider.source()))
	select {
	case version := <-seen:
		require.EqualValues(t, 8, version)
		require.Zero(t, provider.released)
	case <-time.After(5 * time.Second):
		t.Fatal("callback did not see the recovered ref")
	}
	closeBM()
	require.EqualValues(t, 1, provider.released)
	require.Zero(t, provider.next)
	require.Error(t, bm.AttachDataViews(t.Context(), provider.source()))
}

func TestBarrierChannelScope(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	scheduler := newAckCallbackScheduler(mlog.With())
	defer scheduler.notifier.Cancel()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	defer mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).Return(nil).Build().UnPatch()
	for _, ch := range []string{"v1", "p_invalid", "p_badVv0", "p_0v0"} {
		t.Run(ch, func(t *testing.T) {
			msg := message.NewCreateIndexMessageBuilderV2().WithHeader(&message.CreateIndexMessageHeader{}).
				WithBody(&message.CreateIndexMessageBody{}).WithBroadcast([]string{ch}, message.OptBuildBroadcastAckBarrier()).
				MustBuildBroadcast().WithBroadcastID(42)
			task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), scheduler)
			source := (&testViewProvider{}).source()
			require.NoError(t, task.attachDataViews(ctx, &source))
			ack := schemaTestAck(msg, ch, 100)
			require.ErrorIs(t, task.Ack(ctx, ack), merr.ErrServiceInternal)
			require.Nil(t, task.task.AckedCheckpoints[0])
			task.copyAndSetAckedCheckpoints(ack)
			task.task.AckedCheckpoints[0].AckDataVersion = &viewpb.DataVersion{CompactVersion: 1}
			replay := newBroadcastTaskFromProto(task.task, newBroadcasterMetrics(), scheduler)
			require.ErrorIs(t, replay.attachDataViews(ctx, &source), merr.ErrServiceInternal)
			require.False(t, replay.allAckedClosed)
		})
	}
	physical := message.NewCreateIndexMessageBuilderV2().WithHeader(&message.CreateIndexMessageHeader{}).
		WithBody(&message.CreateIndexMessageBody{}).WithClusterLevelBroadcast(message.ClusterChannels{
		Channels: []string{"p", "v1"}, ControlChannel: "p_vcchan",
	}, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast().WithBroadcastID(42)
	control := message.NewCreateIndexMessageBuilderV2().WithHeader(&message.CreateIndexMessageHeader{}).
		WithBody(&message.CreateIndexMessageBody{}).WithBroadcast([]string{"p_vcchan"}, message.OptBuildBroadcastAckBarrier()).
		MustBuildBroadcast().WithBroadcastID(43)
	for _, msg := range []message.BroadcastMutableMessage{physical, control} {
		task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), scheduler)
		task.SetLogger(mlog.With())
		for _, ch := range msg.BroadcastHeader().VChannels {
			require.NoError(t, task.Ack(ctx, schemaTestAck(msg, ch, 100)))
		}
		require.Empty(t, task.dataViewRefs)
		for _, cp := range task.task.AckedCheckpoints {
			require.Nil(t, cp.AckDataVersion)
		}
		replay := newBroadcastTaskFromProto(task.task, newBroadcasterMetrics(), scheduler)
		require.True(t, replay.allAckedClosed)
	}
}

func TestBarrierUsesEachLocalVChannel(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	defer mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).Return(nil).Build().UnPatch()
	scheduler := newAckCallbackScheduler(mlog.With())
	defer scheduler.notifier.Cancel()
	channels := []string{"local_p_7v0", "local_q_81v1"}
	msg := message.NewCreateIndexMessageBuilderV2().WithHeader(&message.CreateIndexMessageHeader{}).
		WithBody(&message.CreateIndexMessageBody{}).WithBroadcast(channels, message.OptBuildBroadcastAckBarrier()).
		MustBuildBroadcast().WithBroadcastID(42)
	task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), scheduler)
	task.SetLogger(mlog.With())
	provider := &testViewProvider{}
	src := provider.source()
	require.NoError(t, task.attachDataViews(ctx, &src))
	for _, ch := range channels {
		require.NoError(t, task.Ack(ctx, schemaTestAck(msg, ch, 100)))
	}
	require.Equal(t, []int64{7, 81}, provider.refreshed)
	task.releaseDataViewRefs()
	replay := newBroadcastTaskFromProto(task.task, newBroadcasterMetrics(), scheduler)
	require.NoError(t, replay.attachDataViews(ctx, &src))
	require.Len(t, provider.restored, 2)
	for i, ch := range msg.BroadcastHeader().VChannels {
		version := replay.dataViewRefs[ch].Version().CompactVersion
		require.Equal(t, task.task.AckedCheckpoints[i].AckDataVersion.CompactVersion, version)
		require.Equal(t, provider.refreshed[version-1], provider.restored[i])
	}
	replay.releaseDataViewRefs()
	require.EqualValues(t, 4, provider.released)
}

func TestLegacyTruncateBarrierRetryAndRecovery(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	defer mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).Return(nil).Build().UnPatch()
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	scheduler := newAckCallbackScheduler(mlog.With())
	defer scheduler.notifier.Cancel()
	const old, current = "p_7v0", "q_7v1"
	msg := message.NewTruncateCollectionMessageBuilderV2().
		WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 7}).
		WithBody(&message.TruncateCollectionMessageBody{}).
		WithBroadcast([]string{old, current}, message.OptBuildBroadcastAckBarrier()).
		MustBuildBroadcast().WithBroadcastID(42)
	task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), scheduler)
	legacy := schemaTestAck(msg, old, 100)
	task.copyAndSetAckedCheckpoints(legacy)
	recovered := newBroadcastTaskFromProto(task.task, newBroadcasterMetrics(), scheduler)
	recovered.SetLogger(mlog.With())
	provider := &testViewProvider{}
	src := provider.source()
	require.NoError(t, recovered.attachDataViews(ctx, &src))
	callback, err := registry.ResolveMessageAckOnceCallback(ctx, message.MessageTypeTruncateCollectionV2)
	require.NoError(t, err)
	require.Nil(t, callback)
	require.NoError(t, recovered.Ack(ctx, legacy))
	require.Zero(t, provider.next)
	require.Empty(t, provider.restored)
	ack := schemaTestAck(msg, current, 101)
	require.NoError(t, recovered.Ack(ctx, ack))
	recovered.releaseDataViewRefs()
	replay := newBroadcastTaskFromProto(recovered.task, newBroadcasterMetrics(), scheduler)
	replay.SetLogger(mlog.With())
	require.NoError(t, replay.attachDataViews(ctx, &src))
	require.Equal(t, []int64{7}, provider.restored)
	all := 0
	registry.RegisterTruncateCollectionV2AckCallback(func(_ context.Context, r message.BroadcastResultTruncateCollectionMessageV2) error {
		all++
		require.Nil(t, r.Results[old].DataView)
		require.Nil(t, r.Results[old].AckDataVersion)
		require.EqualValues(t, 100, r.Results[old].TimeTick)
		require.EqualValues(t, 1, r.Results[current].DataView().DataVersion.CompactVersion)
		require.EqualValues(t, 1, provider.released)
		if all == 1 {
			return merr.ErrServiceUnavailable
		}
		return nil
	})
	require.NoError(t, scheduler.executeAckCallback(replay, scheduler.rkLocker.Lock()))
	require.Equal(t, 2, all)
	require.EqualValues(t, 1, provider.next)
	require.EqualValues(t, 2, provider.released)
}

func TestLegacyRetirementBarriersRequireRecordedVersion(t *testing.T) {
	paramtable.Init()
	const ch = "p_7v0"
	channels := []string{ch}
	for _, msg := range []message.BroadcastMutableMessage{
		message.NewTruncateCollectionMessageBuilderV2().WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 7}).
			WithBody(&message.TruncateCollectionMessageBody{}).WithBroadcast(channels, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast(),
		message.NewDropPartitionMessageBuilderV1().WithHeader(&message.DropPartitionMessageHeader{CollectionId: 7, PartitionId: 8}).
			WithBody(&message.DropPartitionRequest{}).WithBroadcast(channels, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast(),
	} {
		t.Run(msg.MessageType().String(), func(t *testing.T) {
			scheduler := newAckCallbackScheduler(mlog.With())
			defer scheduler.notifier.Cancel()
			msg = msg.WithBroadcastID(42)
			task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), scheduler)
			task.copyAndSetAckedCheckpoints(schemaTestAck(msg, ch, 100))
			task.task.AckedCheckpoints[0].AckDataVersion = &viewpb.DataVersion{CompactVersion: 9}
			replay := newBroadcastTaskFromProto(task.task, newBroadcasterMetrics(), scheduler)
			provider := &testViewProvider{failExact: true}
			source := provider.source()
			require.ErrorIs(t, replay.attachDataViews(t.Context(), &source), merr.ErrDataIntegrity)
			require.True(t, replay.needsDataViews())
			require.Empty(t, replay.dataViewRefs)
			require.Zero(t, provider.next)
			_, results := replay.BroadcastResult()
			require.EqualValues(t, 9, results[ch].AckDataVersion.CompactVersion)
			require.EqualValues(t, 100, results[ch].TimeTick)
		})
	}
}
