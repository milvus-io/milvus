package mvcc

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestReplicaRefreshAfterWriterDrops(t *testing.T) {
	reader := NewReplicaQueryMVCCManager(1)
	writer := NewQueryMVCCManager(2)
	writer.ApplyRecoveryBarrier("live", 2)
	reader.ObserveReplica([]message.ImmutableMessage{createQueryTestMessage(t, 2, "", message.MessageTypeRecoveryBarrier, false, true).IntoImmutableMessage(nil)}, 2)
	reader.RefreshReplicaAfterDrops(writer)
	for i := range 64 {
		vc := "v" + strconv.Itoa(i)
		tick := uint64(3 + i*2)
		create := createQueryTestMessage(t, tick, vc, message.MessageTypeCreateCollection, false, true).IntoImmutableMessage(nil)
		drop := createQueryTestMessage(t, tick+1, vc, message.MessageTypeDropCollection, false, true).IntoImmutableMessage(nil)
		writer.Publish(queryMVCCMessages([]message.ImmutableMessage{create}), tick, nil)
		reader.ObserveReplica([]message.ImmutableMessage{create, drop}, tick+1)
		reader.RefreshReplicaAfterDrops(writer)
		require.Equal(t, tick+1, reader.replica.dropped[vc])
		require.Empty(t, reader.frontiers)

		writer.Publish(queryMVCCMessages([]message.ImmutableMessage{drop}), tick+1, nil)
		reader.RefreshReplicaAfterDrops(writer)
		require.Empty(t, reader.replica.dropped)
		require.Empty(t, reader.replica.created)
		require.Len(t, writer.frontiers, 1)
		// Demotion can deliver a delayed seed from before Drop.
		reader.SeedReplica(tick, map[string]*viewpb.QueryPlanMVCC{vc: {GrowingTimetick: tick}})
		_, ok := reader.ReplicaSnapshot(vc, 0)
		require.False(t, ok)
		live, ok := reader.ReplicaSnapshot("live", 0)
		require.True(t, ok)
		require.EqualValues(t, 2, live.GrowingTimetick)
	}
}

func TestQueryMVCCEmptyRange(t *testing.T) {
	cm := NewQueryMVCCManager(90)
	cm.ApplyRecoveryBarrier("v", 100)
	after, through := cm.EmptyRange()
	require.EqualValues(t, 100, after)
	require.Equal(t, after, through)

	var calls int
	cm.SetEmptyRangeListener(func(after, through uint64) {
		// Subscribe also reads the manager from the publisher side.
		gotAfter, gotThrough := cm.EmptyRange()
		require.Equal(t, after, gotAfter)
		require.Equal(t, through, gotThrough)
		calls++
	})
	cm.Publish(nil, 120, nil)
	cm.Confirm(120, false)
	insert := createQueryTestMessage(t, 140, "v", message.MessageTypeInsert, false, true)
	publishQueryTestPrefix(t, cm, 150, insert)
	// Query publication leads confirmation. Do not expose the insert as idle
	// if a subscription starts while the physical append is in flight.
	after, through = cm.EmptyRange()
	require.EqualValues(t, 100, after)
	require.EqualValues(t, 120, through)
	cm.Confirm(150, true)
	cm.SetEmptyRangeListener(nil)
	cm.Publish(nil, 200, nil)
	cm.Confirm(200, false)
	cm.Confirm(130, true)
	after, through = cm.EmptyRange()
	require.EqualValues(t, 150, after)
	require.EqualValues(t, 200, through)
	require.Equal(t, 2, calls)
	pair, ok := cm.Snapshot("v", 200)
	require.True(t, ok)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 140, TransformingTimetick: 100}, pair)
}

func TestReplicaQueryMVCCBaseline(t *testing.T) {
	cm := NewReplicaQueryMVCCManager(100)
	observe := func(tick uint64, vc string, kind message.MessageType) {
		cm.ObserveReplica([]message.ImmutableMessage{createQueryTestMessage(t, tick, vc, kind, false, true).IntoImmutableMessage(nil)}, tick)
	}
	check := func(growing, transform uint64) {
		actual, ok := cm.ReplicaSnapshot("v", 0)
		require.Equal(t, growing > 0, ok)
		require.Equal(t, growing, actual.GetGrowingTimetick())
		require.Equal(t, transform, actual.GetTransformingTimetick())
	}
	cm.SeedReplica(0, nil)
	observe(90, "v", message.MessageTypeCreateCollection)
	observe(110, "v", message.MessageTypeInsert)
	check(0, 0)
	seed := map[string]*viewpb.QueryPlanMVCC{"v": {GrowingTimetick: 90, TransformingTimetick: 80}}
	cm.SeedReplica(100, seed)
	check(110, 80)
	observe(112, "", message.MessageTypeFlushAll)
	check(110, 112)
	observe(115, "v", message.MessageTypeDelete)
	check(115, 115)
	observe(120, "v", message.MessageTypeFlush)
	check(115, 120)
	observe(122, "v", message.MessageTypeUpsert)
	check(122, 122)
	upsert := message.NewUpsertMessageBuilderV2().WithVChannel("v").WithHeader(&message.UpsertMessageHeader{}).WithBody(&message.UpsertMessageBody{}).MustBuildMutable().WithTimeTick(125)
	cm.ObserveReplica([]message.ImmutableMessage{upsert.IntoImmutableMessage(nil)}, 125)
	check(125, 122)
	cm.SeedReplica(160, map[string]*viewpb.QueryPlanMVCC{"v": {GrowingTimetick: 155, TransformingTimetick: 145}})
	check(125, 125)
	cm.SeedReplica(120, seed)
	observe(130, "", message.MessageTypeTimeTick)
	check(130, 130)
	observe(170, "v", message.MessageTypeDropCollection)
	cm.SeedReplica(165, seed)
	check(0, 0)
	cm.SeedReplica(180, nil)
	check(0, 0)
	observe(190, "v", message.MessageTypeRestoreSnapshot)
	check(190, 190)
	observe(191, "v", message.MessageTypeDropCollection)
	observe(192, "v", message.MessageTypeCreateCollection)
	check(192, 192)
	barrier := message.NewMVCCBarrierMessageBuilderV2().WithAllVChannel().WithHeader(&message.MVCCBarrierMessageHeader{Vchannels: []string{"v"}}).WithBody(&message.MVCCBarrierMessageBody{}).MustBuildMutable().WithTimeTick(200)
	cm.ObserveReplica([]message.ImmutableMessage{barrier.IntoImmutableMessage(nil)}, 200)
	check(200, 200)
	observe(220, "", message.MessageTypeRecoveryBarrier)
	check(220, 220)
	pair, ok := cm.ReplicaSnapshot("historical", 0)
	require.False(t, ok)
	require.Nil(t, pair)
	observe(225, "v", message.MessageTypeDropCollection)
	cm.SeedReplica(230, nil)
	require.Empty(t, cm.replica.dropped)
	observe(240, "", message.MessageTypeRecoveryBarrier)
	check(0, 0)
}

func TestReplicaQueryMVCCTransactions(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		cm := NewReplicaQueryMVCCManager(50)
		cm.SeedReplica(50, map[string]*viewpb.QueryPlanMVCC{"v": {GrowingTimetick: 50, TransformingTimetick: 40}})
		txnCtx := message.TxnContext{TxnID: 1, Keepalive: time.Second}
		freeze := func(m message.MutableMessage, tick uint64) message.ImmutableMessage {
			return m.WithTxnContext(txnCtx).WithTimeTick(tick).WithLastConfirmed(walimplstest.NewTestMessageID(1)).IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tick)))
		}
		begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v").WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable()
		builder := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(freeze(begin, 60)))
		builder.Add(freeze(createQueryTestMessage(t, 61, "v", message.MessageTypeInsert, false, true), 61))
		transform := uint64(40)
		if mixed {
			builder.Add(freeze(createQueryTestMessage(t, 62, "v", message.MessageTypeDelete, false, true), 62))
			transform = 70
		}
		commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v").WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable()
		txn, err := builder.Build(message.MustAsImmutableCommitTxnMessageV2(freeze(commit, 70)))
		require.NoError(t, err)
		cm.ObserveReplica([]message.ImmutableMessage{txn}, 80)
		pair, ok := cm.ReplicaSnapshot("v", 0)
		require.True(t, ok)
		require.EqualValues(t, 70, pair.GrowingTimetick)
		require.Equal(t, transform, pair.TransformingTimetick)
	}
}

func TestReplicaMembershipAndSeedPruning(t *testing.T) {
	cm := NewReplicaQueryMVCCManager(1)
	observe := func(tick uint64, vc string, kind message.MessageType) {
		cm.ObserveReplica([]message.ImmutableMessage{createQueryTestMessage(t, tick, vc, kind, false, true).IntoImmutableMessage(nil)}, tick)
	}
	observe(2, "p_vcchan", message.MessageTypeCreateCollection)
	require.Empty(t, cm.replica.created)
	observe(3, "p_vcchan", message.MessageTypeDropCollection)
	require.Empty(t, cm.replica.dropped)
	observe(4, "dead", message.MessageTypeDropCollection)
	observe(5, "dead", message.MessageTypeInsert)
	barrier := message.NewMVCCBarrierMessageBuilderV2().WithAllVChannel().WithHeader(&message.MVCCBarrierMessageHeader{Vchannels: []string{"dead", "p_vcchan"}}).WithBody(&message.MVCCBarrierMessageBody{}).MustBuildMutable().WithTimeTick(6)
	cm.ObserveReplica([]message.ImmutableMessage{barrier.IntoImmutableMessage(nil)}, 6)
	require.Empty(t, cm.frontiers)
	observe(7, "historical", message.MessageTypeInsert)
	observe(8, "old", message.MessageTypeCreateCollection)
	observe(9, "new", message.MessageTypeRestoreSnapshot)
	cm.SeedReplica(8, nil)
	require.Len(t, cm.frontiers, 1)
	require.Equal(t, map[string]uint64{"new": 9}, cm.replica.created)
	pair, ok := cm.ReplicaSnapshot("new", 0)
	require.True(t, ok)
	require.EqualValues(t, 9, pair.GrowingTimetick)
}
