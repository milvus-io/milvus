package mvcc

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func createQueryTestMessage(t *testing.T, tt uint64, vc string, typ message.MessageType, txn bool, persisted bool) message.MutableMessage {
	t.Helper()
	properties := map[string]string{"_t": strconv.FormatInt(int64(typ), 10), "_vc": vc}
	if !persisted {
		properties["_np"] = ""
	}
	msg := message.NewMutableMessageBeforeAppend(nil, properties).WithTimeTick(tt)
	if typ == message.MessageTypeUpsert {
		msg = message.NewUpsertMessageBuilderV2().WithVChannel(vc).WithHeader(&message.UpsertMessageHeader{DeleteRows: 1}).WithBody(&message.UpsertMessageBody{}).MustBuildMutable().WithTimeTick(tt)
	}
	if txn {
		msg = msg.WithTxnContext(message.TxnContext{})
	}
	return msg
}

func TestUpsertPublishesGrowingAndTransformTogether(t *testing.T) {
	cm := NewQueryMVCCManager(10)
	cm.ApplyRecoveryBarrier("v", 10)
	upsert := createQueryTestMessage(t, 20, "v", message.MessageTypeUpsert, false, true)
	cm.ObserveAppend(upsert)
	publishQueryTestPrefix(t, cm, 20, upsert)
	actual, ready := cm.Snapshot("v", 20)
	require.True(t, ready)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 20, TransformingTimetick: 20}, actual)
}

func publishQueryTestPrefix(t *testing.T, cm *QueryMVCCManager, through uint64, msgs ...message.MutableMessage) {
	t.Helper()
	immutable := make([]message.ImmutableMessage, 0, len(msgs))
	for _, msg := range msgs {
		immutable = append(immutable, msg.IntoImmutableMessage(nil))
	}
	cm.Publish(queryMVCCMessages(immutable), through, nil)
}

func TestQueryMVCCPublishesOneCompletePrefix(t *testing.T) {
	cm := NewQueryMVCCManager(100)
	cm.ApplyRecoveryBarrier("v", 100)
	deletion := createQueryTestMessage(t, 150, "v", message.MessageTypeDelete, false, true)
	insert := createQueryTestMessage(t, 200, "v", message.MessageTypeInsert, false, true)
	cm.ObserveAppend(insert) // Delete's append/ACK is still outstanding.
	minimum := cm.Minimum("v", true)
	require.EqualValues(t, 200, minimum)
	old, ready := cm.Snapshot("v", minimum)
	require.False(t, ready)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 100, TransformingTimetick: 100}, old)
	weak, ready := cm.Snapshot("v", cm.Minimum("v", false))
	require.True(t, ready)
	require.Equal(t, old, weak)
	later := createQueryTestMessage(t, 250, "v", message.MessageTypeInsert, false, true)
	cm.ObserveAppend(later)
	publishQueryTestPrefix(t, cm, 200, deletion, insert)
	snapshot, err := cm.WaitSnapshot(t.Context(), "v", minimum)
	require.NoError(t, err)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 200, TransformingTimetick: 150}, snapshot)
	// ACK publication ran before the delayed append callbacks. They cannot
	// regress the complete pair or replace a newer pending lower bound.
	cm.ObserveAppend(deletion)
	cm.ObserveAppend(insert)
	require.EqualValues(t, 250, cm.Minimum("v", true))
	publishQueryTestPrefix(t, cm, 300, later)
	snapshot, ready = cm.Snapshot("v", 300)
	require.True(t, ready)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 250, TransformingTimetick: 150}, snapshot)
	require.Empty(t, cm.pending)
}

func TestQueryMVCCPublicationOwnsCreateAndDrop(t *testing.T) {
	for _, callbacksFirst := range []bool{false, true} {
		t.Run(strconv.FormatBool(callbacksFirst), func(t *testing.T) {
			cm := NewQueryMVCCManager(10)
			create := createQueryTestMessage(t, 20, "v", message.MessageTypeCreateCollection, false, true)
			insert := createQueryTestMessage(t, 30, "v", message.MessageTypeInsert, false, true)
			drop := createQueryTestMessage(t, 40, "v", message.MessageTypeDropCollection, false, true)
			if callbacksFirst {
				cm.ObserveAppend(create)
				cm.ObserveAppend(insert)
				cm.ObserveAppend(drop)
			}
			// The full ACK prefix may be published before any append callback runs.
			publishQueryTestPrefix(t, cm, 40, create, insert, drop)
			if !callbacksFirst {
				cm.ObserveAppend(create)
				cm.ObserveAppend(insert)
				cm.ObserveAppend(drop)
			}
			require.Empty(t, cm.frontiers)
			require.Empty(t, cm.pending)
			cm.ApplyRecoveryBarrier("live", 40)
			cm.Publish(nil, 50, []string{"v", "unknown", "live"})
			_, err := cm.WaitSnapshot(t.Context(), "v", 40)
			require.ErrorIs(t, err, merr.ErrChannelNotFound)
			require.Equal(t, map[string]QueryVChannelMVCC{"live": {GrowingTimetick: 50, TransformingTimetick: 50}}, cm.frontiers)
			// Internal messages after Drop cannot recreate membership either.
			late := createQueryTestMessage(t, 60, "v", message.MessageTypeFlush, false, true)
			cm.ObserveAppend(late)
			publishQueryTestPrefix(t, cm, 70, late)
			require.NotContains(t, cm.frontiers, "v")
			require.Empty(t, cm.pending)
		})
	}
}

func TestQueryMVCCCreatePublishedBeforeCallback(t *testing.T) {
	cm := NewQueryMVCCManager(10)
	create := createQueryTestMessage(t, 20, "v", message.MessageTypeCreateCollection, false, true)
	insert := createQueryTestMessage(t, 30, "v", message.MessageTypeInsert, false, true)
	publishQueryTestPrefix(t, cm, 20, create)
	cm.ObserveAppend(insert)
	cm.ObserveAppend(create)
	require.EqualValues(t, 30, cm.Minimum("v", true))
	publishQueryTestPrefix(t, cm, 30, insert)
	current, ready := cm.Snapshot("v", 30)
	require.True(t, ready)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 30, TransformingTimetick: 20}, current)
}

func TestQueryMVCCRestoreCreatesChannelAtPublishedPrefix(t *testing.T) {
	cm := NewQueryMVCCManager(10)
	restore := createQueryTestMessage(t, 20, "restored", message.MessageTypeRestoreSnapshot, false, true)
	cm.ObserveAppend(restore)
	_, ready := cm.Snapshot("restored", cm.Minimum("restored", false))
	require.False(t, ready)
	publishQueryTestPrefix(t, cm, 20, restore)
	current, err := cm.WaitSnapshot(t.Context(), "restored", 20)
	require.NoError(t, err)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 20, TransformingTimetick: 20}, current)
	insert := createQueryTestMessage(t, 30, "restored", message.MessageTypeInsert, false, true)
	publishQueryTestPrefix(t, cm, 30, insert)
	cm.ObserveAppend(restore)
	current, err = cm.WaitSnapshot(t.Context(), "restored", 30)
	require.NoError(t, err)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 30, TransformingTimetick: 20}, current)
}

func TestQueryMVCCMessageProjection(t *testing.T) {
	for _, kind := range []message.MessageType{message.MessageTypeInsert, message.MessageTypeDelete, message.MessageTypeCommitTxn, message.MessageTypeFlush, message.MessageTypeManualFlush, message.MessageTypeCommitImport, message.MessageTypeCreateSnapshot, message.MessageTypeDropPartition, message.MessageTypeRestoreSnapshot} {
		t.Run(kind.String(), func(t *testing.T) {
			cm := NewQueryMVCCManager(100)
			cm.ApplyRecoveryBarrier("v", 100)
			msg := createQueryTestMessage(t, 150, "v", kind, kind == message.MessageTypeCommitTxn, true)
			cm.ObserveAppend(msg)
			require.EqualValues(t, 150, cm.Minimum("v", true))
			publishQueryTestPrefix(t, cm, 200, msg)
			got, ready := cm.Snapshot("v", 200)
			require.True(t, ready)
			expected := QueryVChannelMVCC{GrowingTimetick: 100, TransformingTimetick: 150}
			if kind == message.MessageTypeInsert {
				expected = QueryVChannelMVCC{GrowingTimetick: 150, TransformingTimetick: 100}
			}
			if kind == message.MessageTypeDelete || kind == message.MessageTypeCommitTxn || kind == message.MessageTypeRestoreSnapshot {
				expected = QueryVChannelMVCC{GrowingTimetick: 150, TransformingTimetick: 150}
			}
			require.Equal(t, expected, got)
		})
	}
}

func TestQueryMVCCUncommittedAndGlobalPublication(t *testing.T) {
	cm := NewQueryMVCCManager(100)
	cm.ApplyRecoveryBarrier("v", 100)
	cm.ApplyRecoveryBarrier("other", 100)
	body := createQueryTestMessage(t, 150, "v", message.MessageTypeDelete, true, true)
	cm.ObserveAppend(body)
	require.EqualValues(t, 100, cm.Minimum("v", true))
	publishQueryTestPrefix(t, cm, 160, body)
	current, _ := cm.Snapshot("v", 160)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 100, TransformingTimetick: 100}, current)
	global := message.NewMutableMessageBeforeAppend(nil, map[string]string{
		"_t":   strconv.FormatInt(int64(message.MessageTypeCreateAllSnapshots), 10),
		"_vc":  "p1_vcchan",
		"_pcl": "",
	}).WithTimeTick(200)
	cm.ObserveAppend(global)
	require.EqualValues(t, 200, cm.Minimum("other", true))
	publishQueryTestPrefix(t, cm, 200, global)
	for _, channel := range []string{"v", "other"} {
		got, _ := cm.Snapshot(channel, 200)
		require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 100, TransformingTimetick: 200}, got)
	}
	require.Zero(t, cm.pendingAll)
}

func TestQueryMVCCWaitAndRecovery(t *testing.T) {
	cm := NewQueryMVCCManager(100)
	cm.ApplyRecoveryBarrier("v", 100)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := cm.WaitSnapshot(canceled, "v", 200)
	require.ErrorIs(t, err, context.Canceled)
	// A new channel waits for ordered Create publication, not its append callback.
	create := createQueryTestMessage(t, 200, "new", message.MessageTypeCreateCollection, false, true)
	cm.ObserveAppend(create)
	_, ready := cm.Snapshot("new", cm.Minimum("new", false))
	require.False(t, ready)
	publishQueryTestPrefix(t, cm, 200, create)
	got, err := cm.WaitSnapshot(t.Context(), "new", 200)
	require.NoError(t, err)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 200, TransformingTimetick: 200}, got)
	// A recovered owner uses only live channels at its own complete opening fence.
	replacement := NewQueryMVCCManager(300)
	replacement.ApplyRecoveryBarrier("new", 300)
	got, err = replacement.WaitSnapshot(t.Context(), "new", replacement.Minimum("new", true))
	require.NoError(t, err)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 300, TransformingTimetick: 300}, got)
	_, err = replacement.WaitSnapshot(t.Context(), "v", 300)
	require.ErrorIs(t, err, merr.ErrChannelNotFound)
}

func queryMVCCMessages(messages []message.ImmutableMessage) func(func(message.ImmutableMessage, bool) bool) {
	return func(yield func(message.ImmutableMessage, bool) bool) {
		for _, msg := range messages {
			if !yield(msg, false) {
				return
			}
		}
	}
}

func TestQueryMVCCSnapshotAtRequiresCompletePrefix(t *testing.T) {
	cm := NewQueryMVCCManager(100)
	cm.ApplyRecoveryBarrier("v", 100)
	deletion := createQueryTestMessage(t, 150, "v", message.MessageTypeDelete, false, true)
	insert := createQueryTestMessage(t, 200, "v", message.MessageTypeInsert, false, true)
	cm.ObserveAppend(insert) // An earlier Delete still prevents prefix publication.
	_, ready := cm.SnapshotAt("v", 175)
	require.False(t, ready, "append completion cannot certify a historical cutoff")
	publishQueryTestPrefix(t, cm, 250, deletion, insert)
	got, ready := cm.SnapshotAt("v", 175)
	require.True(t, ready)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 175, TransformingTimetick: 150}, got)
	original, _ := cm.Snapshot("v", 250)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 200, TransformingTimetick: 150}, original, "clipping must not mutate published frontiers")
	_, ready = cm.SnapshotAt("v", 251)
	require.False(t, ready)
	got, ready = cm.SnapshotAt("absent", 175)
	require.True(t, ready)
	require.Equal(t, QueryVChannelMVCC{}, got)
}

// Compare the real frontier projection against scalar-B row visibility, rather
// than duplicating the min formula as the expected result. Flush moves existing
// rows to the sealed executor; Import publishes sealed rows directly. Every
// later prefix rechecks earlier B values, modeling iterator retries after new
// inserts, deletes, commits and growing-to-sealed handoffs.
func TestQueryMVCCSnapshotAtMatchesScalarVisibility(t *testing.T) {
	type row struct {
		inserted, deleted uint64
		sealed            bool
	}
	kinds := []message.MessageType{
		message.MessageTypeInsert, message.MessageTypeDelete, message.MessageTypeFlush,
		message.MessageTypeCommitImport, message.MessageTypeCommitTxn, message.MessageTypeCommitTxn,
	}
	const insertOnlyTxn = 4
	const mixedTxn = 5
	const historyCount = 6 * 6 * 6
	for history := range historyCount {
		cm := NewQueryMVCCManager(1)
		cm.ApplyRecoveryBarrier("v", 1)
		var rows []row
		remaining := history
		for step := range 3 {
			op := remaining % len(kinds)
			remaining /= len(kinds)
			ts := uint64((step + 1) * 10)
			msg := createQueryTestMessage(t, ts, "v", kinds[op], op >= insertOnlyTxn, true).IntoImmutableMessage(nil)
			cm.Publish(func(yield func(message.ImmutableMessage, bool) bool) {
				yield(msg, op == insertOnlyTxn)
			}, ts+2, nil)
			switch op {
			case 1, mixedTxn: // Delete all previously inserted live rows.
				for i := range rows {
					if rows[i].deleted == 0 {
						rows[i].deleted = ts
					}
				}
			case 2: // A new View serves flushed rows on the sealed executor.
				for i := range rows {
					rows[i].sealed = true
				}
			}
			if op == 0 || op == 3 || op == insertOnlyTxn || op == mixedTxn {
				rows = append(rows, row{inserted: ts, sealed: op == 3})
			}
			for barrier := uint64(1); barrier <= ts+2; barrier++ {
				snapshot, ready := cm.SnapshotAt("v", barrier)
				require.True(t, ready)
				for id, row := range rows {
					want := row.inserted <= barrier && (row.deleted == 0 || row.deleted > barrier)
					executeAt := snapshot.GrowingTimetick
					if row.sealed {
						executeAt = snapshot.TransformingTimetick
					}
					got := row.inserted <= executeAt && (row.deleted == 0 || row.deleted > executeAt)
					require.Equal(t, want, got, "history=%d prefix=%d B=%d row=%d snapshot=%+v", history, ts+2, barrier, id, snapshot)
				}
			}
		}
	}
}

func TestQueryMVCCRetainedACKsDoNotRegressPublishedBarrier(t *testing.T) {
	cm := NewQueryMVCCManager(10)
	create := createQueryTestMessage(t, 20, "v", message.MessageTypeCreateCollection, false, true)
	publishQueryTestPrefix(t, cm, 30, create)
	cm.Publish(nil, 30, []string{"v"})
	// A canceled append entry retains its ACKs. The next sync can include
	// the old Create again, but must preserve the already granted barrier.
	insert := createQueryTestMessage(t, 40, "v", message.MessageTypeInsert, false, true)
	publishQueryTestPrefix(t, cm, 50, create, insert)
	got, ready := cm.Snapshot("v", 50)
	require.True(t, ready)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 40, TransformingTimetick: 30}, got)
	drop := createQueryTestMessage(t, 60, "v", message.MessageTypeDropCollection, false, true)
	publishQueryTestPrefix(t, cm, 70, drop)
	publishQueryTestPrefix(t, cm, 80, create, insert, drop)
	got, ready = cm.Snapshot("v", 80)
	require.True(t, ready)
	require.Zero(t, got)
}

func TestPureUpsertPublishesOnlyGrowing(t *testing.T) {
	cm := NewQueryMVCCManager(10)
	cm.ApplyRecoveryBarrier("v", 10)
	msg := message.NewUpsertMessageBuilderV2().WithVChannel("v").WithHeader(&message.UpsertMessageHeader{}).WithBody(&message.UpsertMessageBody{}).MustBuildMutable().WithTimeTick(20)
	cm.ObserveAppend(msg)
	require.EqualValues(t, 20, cm.Minimum("v", true))
	publishQueryTestPrefix(t, cm, 20, msg)
	actual, ready := cm.Snapshot("v", 20)
	require.True(t, ready)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 20, TransformingTimetick: 10}, actual)
}

func TestWaitSnapshotTargetedPublication(t *testing.T) {
	cm := NewQueryMVCCManager(5)
	cm.ApplyRecoveryBarrier("v", 5)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	const readers = 128
	near, far := make(chan error, readers), make(chan error, readers)
	func() {
		cm.mu.Lock()
		defer cm.mu.Unlock()
		for range readers {
			go func() { _, err := cm.WaitSnapshot(ctx, "v", 20); near <- err }()
			go func() { _, err := cm.WaitSnapshot(ctx, "v", 40); far <- err }()
		}
		require.Eventually(t, func() bool { return cm.throughNotifier.WaiterCount() == 2*readers }, time.Second, time.Millisecond)
	}()
	for tick := uint64(6); tick <= 20; tick++ {
		cm.Publish(nil, tick, []string{"v"})
	}
	for range readers {
		require.NoError(t, <-near)
	}
	require.EqualValues(t, readers, cm.throughNotifier.WaiterCount())
	cm.ApplyRecoveryBarrier("v", 40)
	for range readers {
		require.NoError(t, <-far)
	}
	require.Zero(t, cm.throughNotifier.WaiterCount())
}

func TestUpdatePublishesTransformAtCommittedPrefix(t *testing.T) {
	cm := NewQueryMVCCManager(10)
	cm.ApplyRecoveryBarrier("v", 10)
	update := createQueryTestMessage(t, 20, "v", message.MessageTypeUpdate, false, true)
	cm.ObserveAppend(update)
	require.EqualValues(t, 20, cm.Minimum("v", true))
	_, ready := cm.Snapshot("v", 20)
	require.False(t, ready)
	publishQueryTestPrefix(t, cm, 20, update)
	actual, ready := cm.Snapshot("v", 20)
	require.True(t, ready)
	require.Equal(t, QueryVChannelMVCC{GrowingTimetick: 20, TransformingTimetick: 20}, actual)
}

func TestWriterAndReplicaQueryFrontiers(t *testing.T) {
	writer := NewQueryMVCCManager(0)
	reader := replica.NewBuffer(0)
	defer reader.Close()
	for i, kind := range []message.MessageType{message.MessageTypeCreateCollection, message.MessageTypeInsert, message.MessageTypeDelete, message.MessageTypeUpsert, message.MessageTypeUpdate, message.MessageTypeFlush, message.MessageTypeTimeTick, message.MessageTypeDropCollection, message.MessageTypeRestoreSnapshot} {
		tick := uint64(i + 1)
		batch := []message.ImmutableMessage{createQueryTestMessage(t, tick, "v", kind, false, true).IntoImmutableMessage(nil)}
		writer.Publish(queryMVCCMessages(batch), tick, nil)
		reader.Observe(batch, tick)
		want, ready := writer.Snapshot("v", tick)
		require.True(t, ready)
		got, live := reader.QuerySnapshot("v", 0)
		require.Equal(t, kind != message.MessageTypeDropCollection, live)
		require.Equal(t, want, got, "after %v", kind)
	}
}
