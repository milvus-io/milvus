package replica

import (
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestReplicaQueryMVCCBaseline(t *testing.T) {
	cm := NewBuffer(100)
	observe := func(tick uint64, vc string, kind message.MessageType) {
		cm.Observe([]message.ImmutableMessage{typedRecord(tick, vc, kind)}, tick)
	}
	check := func(growing, transform uint64) {
		actual, ok := cm.QuerySnapshot("v", 0)
		require.Equal(t, growing > 0, ok)
		require.Equal(t, growing, actual.GrowingTimetick)
		require.Equal(t, transform, actual.TransformingTimetick)
	}
	observe(90, "v", message.MessageTypeCreateCollection)
	observe(110, "v", message.MessageTypeInsert)
	check(0, 0)
	observe(111, "", message.MessageTypeRecoveryBarrier)
	check(111, 111)
	observe(112, "", message.MessageTypeFlushAll)
	check(111, 112)
	observe(115, "v", message.MessageTypeDelete)
	check(115, 115)
	observe(120, "v", message.MessageTypeFlush)
	check(115, 120)
	mixed := message.NewUpsertMessageBuilderV2().WithVChannel("v").WithHeader(&message.UpsertMessageHeader{DeleteRows: 1}).WithBody(&message.UpsertMessageBody{}).MustBuildMutable().WithTimeTick(122)
	cm.Observe([]message.ImmutableMessage{mixed.IntoImmutableMessage(nil)}, 122)
	check(122, 122)
	upsert := message.NewUpsertMessageBuilderV2().WithVChannel("v").WithHeader(&message.UpsertMessageHeader{}).WithBody(&message.UpsertMessageBody{}).MustBuildMutable().WithTimeTick(125)
	cm.Observe([]message.ImmutableMessage{upsert.IntoImmutableMessage(nil)}, 125)
	check(125, 122)
	observe(130, "", message.MessageTypeTimeTick)
	check(125, 122)
	observe(170, "v", message.MessageTypeDropCollection)
	check(0, 0)
	check(0, 0)
	observe(190, "v", message.MessageTypeRestoreSnapshot)
	check(190, 190)
	observe(191, "v", message.MessageTypeDropCollection)
	observe(192, "v", message.MessageTypeCreateCollection)
	check(192, 192)
	barrier := message.NewMVCCBarrierMessageBuilderV2().WithAllVChannel().WithHeader(&message.MVCCBarrierMessageHeader{Vchannels: []string{"v"}}).WithBody(&message.MVCCBarrierMessageBody{}).MustBuildMutable().WithTimeTick(200)
	cm.Observe([]message.ImmutableMessage{barrier.IntoImmutableMessage(nil)}, 200)
	check(200, 200)
	observe(220, "", message.MessageTypeRecoveryBarrier)
	check(220, 220)
	pair, ok := cm.QuerySnapshot("historical", 0)
	require.True(t, ok)
	require.EqualValues(t, 220, pair.GrowingTimetick)
	observe(221, "v", message.MessageTypeInsert)
	check(221, 220)
	pair, ok = cm.QuerySnapshot("v", 215)
	require.True(t, ok)
	require.EqualValues(t, 215, pair.GrowingTimetick)
	require.EqualValues(t, 215, pair.TransformingTimetick)
	observe(225, "v", message.MessageTypeDropCollection)
	require.False(t, cm.queryMVCC.dropped["v"].IsZero())
	observe(240, "", message.MessageTypeRecoveryBarrier)
	check(0, 0)
}

func TestReplicaDroppedRetentionPruning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cm := NewBuffer(1)
		observe := func(tick uint64, vc string, kind message.MessageType) {
			cm.Observe([]message.ImmutableMessage{typedRecord(tick, vc, kind)}, tick)
		}
		observe(5, "", message.MessageTypeRecoveryBarrier)
		observe(10, "old", message.MessageTypeDropCollection)
		require.Contains(t, cm.queryMVCC.dropped, "old")

		time.Sleep(replicaDroppedRetention - time.Minute)
		observe(20, "fresh", message.MessageTypeDropCollection)
		require.Contains(t, cm.queryMVCC.dropped, "old")
		require.Contains(t, cm.queryMVCC.dropped, "fresh")

		time.Sleep(time.Minute + time.Second)
		observe(30, "", message.MessageTypeTimeTick)
		require.NotContains(t, cm.queryMVCC.dropped, "old")
		pair, ok := cm.QuerySnapshot("old", 0)
		require.True(t, ok, "a pruned tombstone is indistinguishable from a historical channel")
		require.EqualValues(t, 5, pair.GrowingTimetick)
		_, ok = cm.QuerySnapshot("fresh", 0)
		require.False(t, ok)
		require.Contains(t, cm.queryMVCC.dropped, "fresh")
	})
}

func TestReplicaQueryMVCCTransactions(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		cm := NewBuffer(1)
		cm.Observe([]message.ImmutableMessage{typedRecord(40, "", message.MessageTypeRecoveryBarrier)}, 40)
		txnCtx := message.TxnContext{TxnID: 1, Keepalive: time.Second}
		freeze := func(m message.MutableMessage, tick uint64) message.ImmutableMessage {
			return m.WithTxnContext(txnCtx).WithTimeTick(tick).WithLastConfirmed(walimplstest.NewTestMessageID(1)).IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tick)))
		}
		begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v").WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable()
		builder := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(freeze(begin, 60)))
		builder.Add(freeze(message.NewMutableMessageBeforeAppend(nil, map[string]string{"_vc": "v", "_t": strconv.Itoa(int(message.MessageTypeInsert))}), 61))
		transform := uint64(40)
		if mixed {
			builder.Add(freeze(message.NewMutableMessageBeforeAppend(nil, map[string]string{"_vc": "v", "_t": strconv.Itoa(int(message.MessageTypeDelete))}), 62))
			transform = 70
		}
		commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v").WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable()
		txn, err := builder.Build(message.MustAsImmutableCommitTxnMessageV2(freeze(commit, 70)))
		require.NoError(t, err)
		cm.Observe([]message.ImmutableMessage{txn}, 80)
		pair, ok := cm.QuerySnapshot("v", 0)
		require.True(t, ok)
		require.EqualValues(t, 70, pair.GrowingTimetick)
		require.Equal(t, transform, pair.TransformingTimetick)
	}
}

func TestReplicaMembershipAndControlFiltering(t *testing.T) {
	cm := NewBuffer(1)
	observe := func(tick uint64, vc string, kind message.MessageType) {
		cm.Observe([]message.ImmutableMessage{typedRecord(tick, vc, kind)}, tick)
	}
	observe(2, "p_vcchan", message.MessageTypeCreateCollection)
	require.Empty(t, cm.queryMVCC.created)
	observe(3, "p_vcchan", message.MessageTypeDropCollection)
	require.Empty(t, cm.queryMVCC.dropped)
	observe(4, "dead", message.MessageTypeDropCollection)
	observe(5, "dead", message.MessageTypeInsert)
	barrier := message.NewMVCCBarrierMessageBuilderV2().WithAllVChannel().WithHeader(&message.MVCCBarrierMessageHeader{Vchannels: []string{"dead", "p_vcchan"}}).WithBody(&message.MVCCBarrierMessageBody{}).MustBuildMutable().WithTimeTick(6)
	cm.Observe([]message.ImmutableMessage{barrier.IntoImmutableMessage(nil)}, 6)
	require.Empty(t, cm.queryMVCC.frontiers)
	observe(7, "historical", message.MessageTypeInsert)
	observe(8, "old", message.MessageTypeCreateCollection)
	observe(9, "new", message.MessageTypeRestoreSnapshot)
	require.Len(t, cm.queryMVCC.frontiers, 3)
	require.Equal(t, map[string]uint64{"old": 8, "new": 9}, cm.queryMVCC.created)
	pair, ok := cm.QuerySnapshot("new", 0)
	require.True(t, ok)
	require.EqualValues(t, 9, pair.GrowingTimetick)
}

func TestReplicaQuerySnapshotDuringSpill(t *testing.T) {
	b := NewBuffer(0, WithL1MaxBytes(0), WithL2Config(t.TempDir(), 1<<20, 2<<20))
	defer b.Close()
	var c WriterClock
	const count = 200
	var readers sync.WaitGroup
	deadline := time.Now().Add(10 * time.Second)
	for range 8 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for tick := uint64(1); tick <= count; tick++ {
				if err := b.WaitThroughUntil(t.Context(), deadline, tick); err != nil {
					t.Error(err)
					return
				}
				if err := c.WaitCovered(t.Context(), deadline, b, tick+count); err != nil {
					t.Error(err)
					return
				}
				through := b.Through()
				pair, ok := b.QuerySnapshot("v", through)
				if !ok || pair.GrowingTimetick != through || pair.TransformingTimetick != through {
					t.Errorf("scanner at %d, snapshot %+v (ok=%v)", through, pair, ok)
					return
				}
			}
		}()
	}
	for tick := uint64(1); tick <= count; tick++ {
		b.Observe([]message.ImmutableMessage{typedRecord(tick, "", message.MessageTypeRecoveryBarrier)}, tick)
		c.Observe(1, tick, tick+count)
	}
	readers.Wait()
	b.disk.pending.Wait()
	require.NotEmpty(t, b.disk.segments)
}
