package recovery

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	memkv "github.com/milvus-io/milvus/internal/kv/mem"
	"github.com/milvus-io/milvus/internal/metacache"
	catalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	coordresource "github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Use the real catalog encoding and persistence path over an in-memory store.
type promotionKV struct{ *memkv.MemoryKV }

func (*promotionKV) GetPath(key string) string { return key }
func (*promotionKV) CompareVersionAndSwap(context.Context, string, int64, string) (bool, error) {
	panic("unexpected CAS")
}

type promotionView struct {
	qviews.DataViewRef
	version int64
}

func (v *promotionView) Version() *viewpb.DataVersion {
	return &viewpb.DataVersion{CompactVersion: v.version}
}
func (*promotionView) Deref() {}

func TestForcePromoteRepairsBarrierDependencies(t *testing.T) {
	for _, scenario := range []string{"causal_chain", "restore", "cross_incomplete"} {
		t.Run(scenario, func(t *testing.T) { runPromotionRepair(t, scenario) })
	}
}

func runPromotionRepair(t *testing.T, scenario string) {
	paramtable.Init()
	registry.ResetRegistration()
	defer registry.ResetRegistration()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	store := catalog.NewCataLog(&promotionKV{memkv.NewMemoryKV()})
	coordresource.InitForTest(coordresource.OptStreamingCatalog(store))
	const control = "p0_vcchan"
	promote := message.NewAlterReplicateConfigMessageBuilderV2().
		WithHeader(&message.AlterReplicateConfigMessageHeader{ForcePromote: true}).
		WithBody(&message.AlterReplicateConfigMessageBody{}).
		WithClusterLevelBroadcast(message.ClusterChannels{Channels: []string{"p0", "p1"}, ControlChannel: control}, message.OptBuildBroadcastAckSyncUp()).
		MustBuildBroadcast().OverwriteBroadcastHeader(100, message.NewExclusiveClusterResourceKey())
	// Recover promotion before delivering its WAL batch to either consumer.
	require.NoError(t, store.SaveBroadcastTask(ctx, 100, &streamingpb.BroadcastTask{
		Message: promote.IntoMessageProto(), State: streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING,
	}))
	batches := make(chan []message.ImmutableMessage, 10)
	original := streaming.WAL()
	streaming.SetupNoopWALForTest()
	defer streaming.SetWALForTest(original)
	var tick atomic.Int64
	tick.Store(1000)
	defer mockey.Mock(mockey.GetMethod(streaming.WAL(), "AppendMessages")).To(func(_ context.Context, msgs ...message.MutableMessage) types.AppendResponses {
		res := types.NewAppendResponseN(len(msgs))
		var batch []message.ImmutableMessage
		for i, m := range msgs {
			n := tick.Add(1)
			id := walimplstest.NewTestMessageID(n)
			res.Responses[i].AppendResult = &types.AppendResult{MessageID: id, LastConfirmedMessageID: id, TimeTick: uint64(n)}
			batch = append(batch, m.WithTimeTick(uint64(n)).WithLastConfirmed(id).IntoImmutableMessage(id))
		}
		select {
		case batches <- batch:
		case <-ctx.Done():
		}
		return res
	}).Build().UnPatch()
	var collections [3]atomic.Pointer[metacache.CollectionInfo]
	var attempts [3]atomic.Int32
	var pins atomic.Int64
	created := func(id int64) {
		collections[id].Store(&metacache.CollectionInfo{ID: id, State: etcdpb.CollectionState_CollectionCreated})
	}
	registry.RegisterCreateCollectionV1AckCallback(func(_ context.Context, r message.BroadcastResultCreateCollectionMessageV1) error {
		created(r.Message.Header().CollectionId)
		return nil
	})
	registry.RegisterRestoreSnapshotV2AckCallback(func(_ context.Context, r message.BroadcastResultRestoreSnapshotMessageV2) error {
		id := r.Message.Header().CollectionId
		collections[id].Store(&metacache.CollectionInfo{ID: id, State: etcdpb.CollectionState_CollectionRestoring})
		return nil
	})
	registry.RegisterCreateSnapshotV2AckCallback(func(context.Context, message.BroadcastResultCreateSnapshotMessageV2) error { return nil })
	registry.RegisterCreatePartitionV1AckCallback(func(context.Context, message.BroadcastResultCreatePartitionMessageV1) error { return nil })
	registry.RegisterAlterReplicateConfigV2AckCallback(func(context.Context, message.BroadcastResultAlterReplicateConfigMessageV2) error { return nil })
	coord, err := broadcaster.RecoverBroadcaster(ctx)
	require.NoError(t, err)
	defer coord.Close()
	defer mockey.Mock(mockey.GetMethod(streaming.WAL(), "Broadcast")).Return(coord).Build().UnPatch()
	require.NoError(t, coord.AttachDataViews(ctx, broadcaster.DataViewSource{Refresh: func(_ context.Context, id int64) (qviews.DataViewRef, error) {
		if !collections[id].Load().IsCreated() {
			attempts[id].Add(1)
			return nil, merr.ErrServiceNotReady
		}
		return &promotionView{version: pins.Add(1)}, nil
	}}))
	modules := map[string]*broadcastAckModule{}
	trackers := map[string]*messageack.Tracker{}
	for _, p := range []string{"p0", "p1"} {
		m := newBroadcastAckModule(moduleapi.Runtime{FlushBarrier: &moduleapi.FlushBarrier{}})
		defer m.Close()
		m.retryDelay = time.Millisecond
		modules[p] = m
		trackers[p] = messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	}
	accept := func(msg message.ImmutableMessage, retain bool) func() {
		ch := msg.VChannel()
		p := funcutil.ToPhysicalChannel(ch)
		m := modules[p]
		if message.IsAckBarrier(msg) && !funcutil.IsControlChannel(ch) {
			m.runtime.FlushBarrier.BlockAfter(ch, msg.TimeTick(), msg.TimeTick())
		}
		owner := trackers[p].Track(msg)
		var release func()
		if retain {
			release = owner.Clone().Release
		}
		m.Accept(owner)
		return release
	}
	replicate := func(msg message.BroadcastMutableMessage, ch string, tt int64, retain bool) func() {
		for _, part := range msg.SplitIntoMutableMessage() {
			if part.VChannel() != ch {
				continue
			}
			id := walimplstest.NewTestMessageID(tt)
			return accept(part.WithReplicateHeader(&message.ReplicateHeader{ClusterID: "primary", MessageID: id, LastConfirmedMessageID: id, TimeTick: uint64(tt)}).
				WithTimeTick(uint64(tt)).WithLastConfirmed(id).IntoImmutableMessage(id), retain)
		}
		t.Fatal("missing replicated channel", ch)
		return nil
	}
	deliverBatch := func(expected map[uint64][]string) {
		t.Helper()
		for len(expected) > 0 {
			select {
			case batch := <-batches:
				require.NotEmpty(t, batch)
				id := batch[0].BroadcastHeader().BroadcastID
				require.Contains(t, expected, id)
				var got []string
				for _, m := range batch {
					require.Equal(t, id, m.BroadcastHeader().BroadcastID)
					require.Nil(t, m.ReplicateHeader())
					got = append(got, m.VChannel())
					accept(m, false)
				}
				require.ElementsMatch(t, expected[id], got)
				delete(expected, id)
			case <-ctx.Done():
				t.Fatalf("timed out waiting for broadcasts %v", expected)
			}
		}
	}
	deliver := func(id uint64, channels ...string) {
		t.Helper()
		deliverBatch(map[uint64][]string{id: channels})
	}
	rows := func() map[uint64]*streamingpb.BroadcastTask {
		tasks, err := store.ListBroadcastTask(ctx)
		require.NoError(t, err)
		result := map[uint64]*streamingpb.BroadcastTask{}
		for _, task := range tasks {
			m := message.NewBroadcastMutableMessageBeforeAppend(task.Message.Payload, task.Message.Properties)
			result[m.BroadcastHeader().BroadcastID] = task
		}
		return result
	}
	c1 := []string{"p0_1v0", "p1_1v1", control}
	c2 := []string{"p0_2v0", "p1_2v1", control}
	create := func(id int64, channels []string) message.BroadcastMutableMessage {
		var opts []message.OptBuildBroadcast
		if scenario == "cross_incomplete" {
			// Hold both roots at the consuming ACK until both appends arrive.
			opts = append(opts, message.OptBuildBroadcastAckSyncUp())
		}
		return message.NewCreateCollectionMessageBuilderV1().WithHeader(&message.CreateCollectionMessageHeader{CollectionId: id}).
			WithBody(&msgpb.CreateCollectionRequest{}).WithBroadcast(channels, opts...).MustBuildBroadcast().
			OverwriteBroadcastHeader(uint64(id), message.NewSharedClusterResourceKey(), message.NewExclusiveCollectionNameResourceKey("db", channels[0]))
	}
	snapshot := func(id int64, channels []string) message.BroadcastMutableMessage {
		return message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: id}).
			WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast(channels, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast().
			OverwriteBroadcastHeader(uint64(id+2), message.NewSharedClusterResourceKey(), message.NewExclusiveCollectionNameResourceKey("db", channels[0]))
	}
	first := create(1, c1)
	if scenario == "restore" {
		first = message.NewRestoreSnapshotMessageBuilderV2().WithHeader(&message.RestoreSnapshotMessageHeader{CollectionId: 1}).
			WithBody(&message.RestoreSnapshotMessageBody{}).WithBroadcast(c1, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().
			OverwriteBroadcastHeader(1, first.BroadcastHeader().ResourceKeys.Collect()...)
	}
	replicate(first, c1[1], 10, false)
	replicate(snapshot(1, c1), c1[1], 30, false)
	fence := modules["p1"].runtime.FlushBarrier
	require.Eventually(t, func() bool { return attempts[1].Load() > 0 }, time.Second, time.Millisecond)
	require.False(t, fence.Allows(c1[1], 31))
	// The creating task has a consuming ACK on P1. Its P0 copy is still missing.
	firstRow := rows()[1]
	require.NotZero(t, firstRow.AckedCheckpoints[slices.Index(first.BroadcastHeader().VChannels, c1[1])].GetTimeTick())
	require.Zero(t, firstRow.AckedCheckpoints[slices.Index(first.BroadcastHeader().VChannels, c1[0])].GetTimeTick())
	var release func()
	switch scenario {
	case "causal_chain":
		// Model the flush consumer retaining both the post-cut Insert and
		// T3 until T2 permits the Insert to be persisted.
		insert := message.NewInsertMessageBuilderV1().WithVChannel(c1[1]).
			WithHeader(&message.InsertMessageHeader{CollectionId: 1}).WithBody(&msgpb.InsertRequest{CollectionID: 1}).
			MustBuildMutable().WithTimeTick(40).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(40))
		finishInsert := accept(insert, true)
		require.False(t, fence.Allows(c1[1], 40))
		third := message.NewCreatePartitionMessageBuilderV1().WithHeader(&message.CreatePartitionMessageHeader{CollectionId: 1}).
			WithBody(&msgpb.CreatePartitionRequest{}).WithBroadcast(c1, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().
			OverwriteBroadcastHeader(5, first.BroadcastHeader().ResourceKeys.Collect()...)
		finishThird := replicate(third, c1[1], 50, true)
		release = func() {
			finishInsert()
			finishThird()
		}
	case "cross_incomplete":
		for i, m := range []message.BroadcastMutableMessage{create(2, c2), snapshot(2, c2)} {
			replicate(m, c2[0], int64(20+i*20), false)
			replicate(m, control, int64(21+i*20), false)
		}
		require.Eventually(t, func() bool { return attempts[2].Load() > 0 }, time.Second, time.Millisecond)
		require.False(t, modules["p0"].runtime.FlushBarrier.Allows(c2[0], 41))
	}
	deliver(100, control, "p1")
	// Withhold the supplement until the original BARRIER is durably observed.
	require.Eventually(t, func() bool {
		row := rows()[3]
		if row == nil {
			return false
		}
		header := message.NewBroadcastMutableMessageBeforeAppend(row.Message.Payload, row.Message.Properties).BroadcastHeader()
		i := slices.Index(header.VChannels, c1[1])
		cp := row.ObservedCheckpoints[i]
		return cp.GetTimeTick() == 30 && cp.GetMessageId() != nil && row.AckedCheckpoints[i].GetTimeTick() == 0
	}, time.Second, time.Millisecond)
	if scenario == "cross_incomplete" {
		require.Eventually(t, func() bool { return len(batches) == 2 }, 3*time.Second, time.Millisecond,
			"both create supplements must be submitted before either consuming ACK")
		deliverBatch(map[uint64][]string{1: {c1[0], control}, 2: {c2[1]}})
		deliverBatch(map[uint64][]string{3: {c1[0], control}, 4: {c2[1]}})
	} else {
		deliver(1, c1[0], control)
		deliver(3, c1[0], control)
	}
	if scenario == "restore" {
		require.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, rows()[1].State)
		require.Equal(t, etcdpb.CollectionState_CollectionRestoring, collections[1].Load().State)
		before := attempts[1].Load()
		require.Eventually(t, func() bool { return attempts[1].Load() > before }, time.Second, time.Millisecond)
		require.False(t, fence.Allows(c1[1], 31))
		require.Zero(t, pins.Load())
		created(1) // CompleteRestoreCollection publishes the restored data.
	}
	if release != nil {
		deliver(5, c1[0], control)
		require.Eventually(t, func() bool { return fence.Allows(c1[1], 50) }, time.Second, time.Millisecond)
		row := rows()[5]
		header := message.NewBroadcastMutableMessageBeforeAppend(row.Message.Payload, row.Message.Properties).BroadcastHeader()
		cp := row.ObservedCheckpoints[slices.Index(header.VChannels, c1[1])]
		require.EqualValues(t, 50, cp.GetTimeTick())
		require.NotNil(t, cp.GetMessageId())
		release()
	}
	require.Eventually(t, func() bool {
		for _, row := range rows() {
			if row.State != streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE {
				return false
			}
		}
		return true
	}, 3*time.Second, time.Millisecond)
	require.Empty(t, batches)
	final := rows()
	require.Contains(t, final, uint64(100))
	snapshots := []uint64{3}
	if scenario == "cross_incomplete" {
		snapshots = append(snapshots, 4)
	}
	for _, id := range snapshots {
		row := final[id]
		for _, observed := range row.ObservedCheckpoints {
			require.Zero(t, observed.GetTimeTick())
		}
		header := message.NewBroadcastMutableMessageBeforeAppend(row.Message.Payload, row.Message.Properties).BroadcastHeader()
		for i, ch := range header.VChannels {
			cp := row.AckedCheckpoints[i]
			require.NotZero(t, cp.TimeTick)
			require.Equal(t, ch != control, cp.AckDataVersion != nil, ch)
		}
	}
	require.EqualValues(t, len(snapshots)*2, pins.Load())
	for p, m := range modules {
		require.Eventually(t, func() bool { return trackers[p].CompletedPoint().TimeTick > 1000 }, time.Second, time.Millisecond)
		require.True(t, m.runtime.FlushBarrier.Allows(c1[0], 2000))
		require.True(t, m.runtime.FlushBarrier.Allows(c1[1], 2000))
		require.True(t, m.runtime.FlushBarrier.Allows(c2[0], 2000))
		require.True(t, m.runtime.FlushBarrier.Allows(c2[1], 2000))
	}
}

func TestForcePromoteObservationCursorSurvivesTombstoneGC(t *testing.T) {
	paramtable.Init()
	registry.ResetRegistration()
	defer registry.ResetRegistration()
	registry.RegisterCreatePartitionV1AckCallback(func(context.Context, message.BroadcastResultCreatePartitionMessageV1) error { return nil })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	store := catalog.NewCataLog(&promotionKV{memkv.NewMemoryKV()})
	coordresource.InitForTest(coordresource.OptStreamingCatalog(store))
	coord, err := broadcaster.RecoverBroadcaster(ctx)
	require.NoError(t, err)
	defer coord.Close()
	m := newBroadcastAckModule(moduleapi.Runtime{})
	defer m.Close()
	m.retryDelay = time.Millisecond

	// Two independent lanes finish at different points in the observation
	// pass. The third remains unfinished throughout the promotion retry.
	var observations [4]atomic.Int32
	var attempts atomic.Int32
	observedFirst, resumeFirst := make(chan struct{}), make(chan struct{})
	promoting, retryPromotion := make(chan struct{}), make(chan struct{})
	m.ack = func(ctx context.Context, msg message.ImmutableMessage) error {
		id := msg.BroadcastHeader().BroadcastID
		if id == 4 {
			if attempts.Add(1) == 1 {
				close(promoting)
				select {
				case <-retryPromotion:
					return merr.ErrServiceUnavailable
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}
		return coord.Ack(ctx, msg)
	}
	m.observe = func(ctx context.Context, msgs ...message.ImmutableMessage) error {
		if err := coord.Observe(ctx, msgs...); err != nil {
			return err
		}
		for _, msg := range msgs {
			observations[msg.BroadcastHeader().BroadcastID].Add(1)
		}
		if msgs[0].BroadcastHeader().BroadcastID == 1 {
			close(observedFirst)
			select {
			case <-resumeFirst:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	wait := func(done <-chan struct{}) {
		t.Helper()
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("timed out waiting for ACK progress")
		}
	}
	var retained [4]message.RetainedImmutableMessage
	var released [4]chan struct{}
	for i, ch := range []string{"p_1v0", "p_2v0", "p_3v0"} {
		id := i + 1
		pos := walimplstest.NewTestMessageID(int64(id))
		body := &msgpb.CreatePartitionRequest{}
		if id == 1 {
			// The first RPC must leave the second copy outside its guards.
			body.PartitionName = strings.Repeat("a", maxObserveBatchBytes)
		}
		part := message.NewCreatePartitionMessageBuilderV1().
			WithHeader(&message.CreatePartitionMessageHeader{CollectionId: int64(id)}).
			WithBody(body).WithBroadcast([]string{ch}).
			MustBuildBroadcast().WithBroadcastID(uint64(id)).SplitIntoMutableMessage()[0].
			WithReplicateHeader(&message.ReplicateHeader{ClusterID: "primary", MessageID: pos, LastConfirmedMessageID: pos}).
			WithTimeTick(uint64(id)).WithLastConfirmed(pos).IntoImmutableMessage(pos)
		released[id] = make(chan struct{})
		var task *broadcastAckTask
		owner := message.NewOwnedImmutableMessage(part, func() {
			m.ackTaskMu.Lock()
			if !task.completed || task.inFlight || task.msg != nil {
				t.Error("owner released before publishing completion")
			}
			m.ackTaskMu.Unlock()
			close(released[id])
		})
		retained[id] = owner.Clone()
		m.Accept(owner)
		m.ackTaskMu.Lock()
		task = m.ackTasks[i]
		m.ackTaskMu.Unlock()
	}
	done := make(chan struct{})
	m.Accept(message.NewOwnedImmutableMessage(promotionAckMessage(t, 4), func() { close(done) }))
	wait(observedFirst)
	retained[2].Release()
	wait(released[2])
	close(resumeFirst)
	wait(promoting)
	retained[1].Release()
	wait(released[1])
	require.Eventually(t, func() bool {
		rows, err := store.ListBroadcastTask(ctx)
		if err != nil || len(rows) != 3 {
			return false
		}
		for _, row := range rows {
			if message.NewBroadcastMutableMessageBeforeAppend(row.Message.Payload, row.Message.Properties).BroadcastHeader().BroadcastID != 3 &&
				row.State != streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE {
				return false
			}
		}
		return true
	}, time.Second, time.Millisecond)
	gc := coord.(interface {
		DropTombstones(context.Context, []uint64) error
	})
	require.NoError(t, gc.DropTombstones(ctx, []uint64{1, 2}))
	close(retryPromotion)
	wait(done)
	require.EqualValues(t, 2, attempts.Load())
	require.EqualValues(t, 1, observations[1].Load())
	require.Zero(t, observations[2].Load(), "completed before its turn")
	require.EqualValues(t, 1, observations[3].Load(), "successful observation survives promotion retry")
	rows, err := store.ListBroadcastTask(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 1, "neither GC'd broadcast may be resurrected")
	retained[3].Release()
	wait(released[3])
}
