package replica

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestPinnedRecoveryAndQueryCapture(t *testing.T) {
	b := NewBuffer(10)
	writer, floor, err := b.Pin(true)
	require.NoError(t, err)
	require.EqualValues(t, 10, floor)
	query, _, err := b.Pin(false)
	require.NoError(t, err)
	b.Observe(observed(11, 12, 13), 13)
	b.Truncate(20)
	batch, err := query.Window(t.Context(), 12, "")
	require.NoError(t, err)
	require.Len(t, batch, 2)
	_, err = query.Window(t.Context(), 14, "")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	peek, err := writer.TakeAvailable(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 13, writer.through)
	require.Len(t, peek, 3)
	b.Observe(observed(14), 14)
	require.EqualValues(t, 13, writer.through)
	batch, err = writer.Next(t.Context())
	require.NoError(t, err)
	require.Len(t, batch, 1)
	require.EqualValues(t, 14, batch[0].TimeTick())
	require.EqualValues(t, 10, b.floor)
	query.Close()
	require.EqualValues(t, 14, b.floor)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = writer.Next(canceled)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, b.WaitThrough(canceled, 15), context.Canceled)
	require.NoError(t, b.WaitThrough(t.Context(), 13))

	barrier := message.NewMutableMessageBeforeAppend(nil, map[string]string{}).WithTimeTick(15).IntoImmutableMessage(walimplstest.NewTestMessageID(8))
	txns := utility.NewTxnBuffer(nil, nil)
	_, _, ok := writer.TakeTransactions(barrier)
	require.False(t, ok)
	b.ObserveRecoveryBarrier(barrier, txns, utility.NewTxnTombstones())
	b.Observe([]message.ImmutableMessage{barrier}, 15)
	snapshot, _, ok := writer.TakeTransactions(barrier)
	require.True(t, ok)
	require.NotSame(t, txns, snapshot)
	batch, err = writer.Next(t.Context())
	require.NoError(t, err)
	require.Equal(t, []message.ImmutableMessage{barrier}, batch)
	b.Close()
	_, err = writer.TakeAvailable(t.Context())
	require.ErrorIs(t, err, io.EOF)
	_, err = writer.Next(t.Context())
	require.ErrorIs(t, err, io.EOF)
	require.ErrorIs(t, b.WaitThrough(t.Context(), 20), io.EOF)
	_, _, err = b.Pin(false)
	require.ErrorIs(t, err, io.EOF)
	writer.Close()
}

func TestRecoveryCursorWindowAfter(t *testing.T) {
	b := NewBuffer(10)
	defer b.Close()
	c, floor, err := b.Pin(false)
	require.NoError(t, err)
	batch := observed(11, 12, 12, 14, 15, 15, 17)
	b.Observe(batch, 17)
	b.Truncate(17)

	delta, err := c.WindowAfter(t.Context(), 12, 15, "")
	require.NoError(t, err)
	require.Equal(t, batch[3:6], delta)
	// Mutating the result must not change the pinned window or advance it.
	delta[0] = nil
	full, err := c.Window(t.Context(), 17, "")
	require.NoError(t, err)
	require.Equal(t, batch, full)
	all, err := c.WindowAfter(t.Context(), floor, 17, "")
	require.NoError(t, err)
	require.Equal(t, full, all)

	for _, bounds := range [][2]uint64{{12, 12}, {12, 13}, {17, 17}} {
		empty, err := c.WindowAfter(t.Context(), bounds[0], bounds[1], "")
		require.NoError(t, err)
		require.Empty(t, empty)
	}
	for _, bounds := range [][2]uint64{{9, 17}, {15, 14}, {12, 18}} {
		_, err := c.WindowAfter(t.Context(), bounds[0], bounds[1], "")
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	}

	_, err = c.TakeAvailable(t.Context())
	require.NoError(t, err)
	_, err = c.WindowAfter(t.Context(), 16, 17, "")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	c.Close()
	_, err = c.WindowAfter(t.Context(), 17, 17, "")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestWriterProbeRequiresCurrentLink(t *testing.T) {
	b := NewBuffer(1)
	c, _, err := b.Pin(true)
	require.NoError(t, err)
	defer c.Close()
	probe := message.NewMutableMessageBeforeAppend(nil, map[string]string{}).WithTimeTick(8).IntoImmutableMessage(walimplstest.NewTestMessageID(1))
	id := probe.MessageID()
	b.ObserveRecoveryBarrier(probe, utility.NewTxnBuffer(nil, nil), utility.NewTxnTombstones())
	b.ObserveSwitch(10, id)
	b.ObserveSwitch(9, walimplstest.NewTestMessageID(2))
	b.Truncate(15)
	epoch, start, err := c.WaitWriterBarrier(t.Context(), 0, probe)
	require.NoError(t, err)
	require.EqualValues(t, 10, epoch)
	require.True(t, id.EQ(start))
	epoch, start = b.WriterPosition()
	require.EqualValues(t, 10, epoch)
	require.True(t, id.EQ(start))
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err = c.WaitWriterBarrier(canceled, 10, observed(12)[0])
	require.ErrorIs(t, err, context.Canceled)
	b.Close()
	_, _, err = c.WaitWriterBarrier(t.Context(), 10, probe)
	require.ErrorIs(t, err, io.EOF)
}

func TestRecoveryCursorWindowRange(t *testing.T) {
	b := NewBuffer(10)
	defer b.Close()
	b.Observe(observed(11, 12, 13, 14, 15), 15)
	c, floor, err := b.Pin(false)
	require.NoError(t, err)
	defer c.Close()
	require.EqualValues(t, 10, floor)

	sub, err := c.WindowAfter(t.Context(), 12, 14, "")
	require.NoError(t, err)
	require.Len(t, sub, 2)
	require.EqualValues(t, 13, sub[0].TimeTick())
	require.EqualValues(t, 14, sub[1].TimeTick())
	// Floor protection remains anchored at c.through (10).
	full, err := c.Window(t.Context(), 15, "")
	require.NoError(t, err)
	require.Len(t, full, 5)

	_, err = c.WindowAfter(t.Context(), 9, 14, "")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	_, err = c.WindowAfter(t.Context(), 14, 13, "")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	_, err = c.WindowAfter(t.Context(), 12, 16, "")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)

	// TryWindowRangeL1 serves ranges entirely in L1 without cold I/O.
	l1, ok, err := c.TryWindowRangeL1(12, 14, "")
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, l1, 2)
	l1Filtered, ok, err := c.TryWindowRangeL1(12, 14, "v1")
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, l1Filtered, 2)
	_, _, err = c.TryWindowRangeL1(9, 14, "")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)

	// Once spilled past l1From, TryWindowRangeL1 reports a cold miss (ok=false).
	bSpill := NewBuffer(10, WithL1MaxBytes(0))
	defer bSpill.Close()
	bSpill.Observe(observed(11, 12), 12)
	cSpill, _, err := bSpill.Pin(false)
	require.NoError(t, err)
	defer cSpill.Close()
	_, ok, err = cSpill.TryWindowRangeL1(10, 12, "")
	require.NoError(t, err)
	require.False(t, ok)
}

func TestRecoveryCursorAdvanceToCheckpoint(t *testing.T) {
	// Stale checkpoint=10 with evicted (10, 30]; reader rejects any replay before ID=20.
	m20, m30 := spillMessage(20), spillMessage(30)
	cp1 := walimplstest.NewTestMessageID(10)
	cp2 := walimplstest.NewTestMessageID(20)
	reader := replayLog{m20, m30}
	patch := mockey.Mock(replayLog.ReadRange).To(func(l replayLog, ctx context.Context, start message.MessageID, after, through uint64, vc string) ([]message.ImmutableMessage, error) {
		if start.LT(cp2) {
			return nil, merr.WrapErrServiceUnavailable("replica replay start position was truncated")
		}
		var out []message.ImmutableMessage
		for _, m := range l {
			if m.TimeTick() > after && m.TimeTick() <= through {
				out = append(out, m)
			}
		}
		return out, nil
	}).Build()
	defer patch.UnPatch()

	b := NewBuffer(10, WithCheckpointID(cp1), WithRangeReader(reader), WithL1MaxBytes(0))
	defer b.Close()
	b.Observe([]message.ImmutableMessage{m20, m30}, 30)
	c, _, err := b.Pin(true)
	require.NoError(t, err)
	defer c.Close()

	// Without advancing to catalog checkpoint=20, replay uses stale cp1 and fails.
	_, err = c.TakeAvailable(t.Context())
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)

	// Advancing aligns both buffer checkpoint and cursor, so TakeAvailable succeeds.
	c.AdvanceToCheckpoint(20, cp2)
	got, err := c.TakeAvailable(t.Context())
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.EqualValues(t, 30, got[0].TimeTick())

	// Lagging scanner case: b.through(15) < catalog checkpoint(20).
	// TakeAvailable must return empty without moving c.through backwards, and Next
	// must wait until Observe advances b.through past 20.
	bLag := NewBuffer(10, WithCheckpointID(cp1), WithRangeReader(reader), WithL1MaxBytes(0))
	defer bLag.Close()
	bLag.Observe([]message.ImmutableMessage{spillMessage(15)}, 15)
	cLag, _, err := bLag.Pin(true)
	require.NoError(t, err)
	defer cLag.Close()
	cLag.AdvanceToCheckpoint(20, cp2)
	empty, err := cLag.TakeAvailable(t.Context())
	require.NoError(t, err)
	require.Empty(t, empty)
	require.EqualValues(t, 20, cLag.through)

	nextCh := make(chan []message.ImmutableMessage, 1)
	errCh := make(chan error, 1)
	go func() {
		msgs, nextErr := cLag.Next(t.Context())
		if nextErr != nil {
			errCh <- nextErr
			return
		}
		nextCh <- msgs
	}()
	bLag.Observe([]message.ImmutableMessage{m20}, 20)
	select {
	case <-nextCh:
		t.Fatal("Next returned before b.through exceeded checkpoint")
	case err := <-errCh:
		t.Fatalf("unexpected Next error: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	bLag.Observe([]message.ImmutableMessage{m30}, 30)
	select {
	case msgs := <-nextCh:
		require.Len(t, msgs, 1)
		require.EqualValues(t, 30, msgs[0].TimeTick())
	case err := <-errCh:
		t.Fatalf("unexpected Next error: %v", err)
	case <-time.After(time.Second):
		t.Fatal("Next did not return after b.through advanced past checkpoint")
	}
}

func TestFilteredWindowTierParity(t *testing.T) {
	log := replayLog{
		typedRecord(11, "v1", message.MessageTypeInsert),
		typedRecord(12, "v2", message.MessageTypeCreateSegment),
		typedRecord(13, "", message.MessageTypeTimeTick),
		typedRecord(14, "v1", message.MessageTypeCreateSegment),
		typedRecord(15, "v1", message.MessageTypeDelete),
	}
	for _, tier := range []string{"L1", "held", "L2", "L3"} {
		t.Run(tier, func(t *testing.T) {
			opts := []BufferOption{WithCheckpointID(walimplstest.NewTestMessageID(10))}
			if tier != "L1" {
				opts = append(opts, WithL1MaxBytes(0))
			}
			if tier == "L2" {
				opts = append(opts, WithL2Config(t.TempDir(), 1<<20, 2<<20))
			}
			if tier == "L3" {
				opts = append(opts, WithRangeReader(log))
			}
			b := NewBuffer(10, opts...)
			defer b.Close()
			c, _, err := b.Pin(false)
			require.NoError(t, err)
			defer c.Close()
			if tier == "held" {
				b.TruncateWithID(15, log[4].MessageID())
			}
			flushBatch(b, log...)
			for _, tc := range []struct {
				filter WindowFilter
				want   []uint64
			}{
				{WindowFilter{VChannel: "v1"}, []uint64{13, 14, 15}},
				{WindowFilter{VChannel: "v1", ExactVChannel: true}, []uint64{14, 15}},
				{WindowFilter{VChannel: "v1", ExactVChannel: true, Classes: MessageClassCreateSegment}, []uint64{14}},
				{WindowFilter{VChannel: "v1", ExactVChannel: true, Classes: MessageClassInsert | MessageClassDelete}, []uint64{15}},
				{WindowFilter{VChannel: "missing", ExactVChannel: true}, nil},
				{WindowFilter{VChannel: "missing"}, []uint64{13}},
				{WindowFilter{Classes: MessageClassCreateSegment}, []uint64{12, 14}},
			} {
				got, err := c.WindowAfterWithFilter(t.Context(), 11, 15, tc.filter)
				require.NoError(t, err)
				var ticks []uint64
				for _, m := range got {
					ticks = append(ticks, m.TimeTick())
				}
				require.Equal(t, tc.want, ticks)
				hot, ok, err := c.TryWindowRangeL1WithFilter(11, 15, tc.filter)
				require.NoError(t, err)
				require.Equal(t, tier == "L1", ok)
				if ok {
					require.Equal(t, got, hot)
				}
			}
		})
	}
}

func TestFilteredWindowsReuseObservedClasses(t *testing.T) {
	upsert := message.NewUpsertMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.UpsertMessageHeader{DeleteRows: 1}).WithBody(&message.UpsertMessageBody{}).
		MustBuildMutable().WithTimeTick(12).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(12))
	batch := []message.ImmutableMessage{typedRecord(11, "v1", message.MessageTypeInsert), upsert, spillTxn(t)}
	filter := WindowFilter{VChannel: "v1", ExactVChannel: true, Classes: MessageClassDelete}
	for _, tier := range []string{"held", "L2"} {
		t.Run(tier, func(t *testing.T) {
			var opts []BufferOption
			if tier == "L2" {
				opts = append(opts, WithL2Config(t.TempDir(), 1<<20, 2<<20))
			}
			b := NewBuffer(10, opts...)
			defer b.Close()
			c, _, err := b.Pin(false)
			require.NoError(t, err)
			defer c.Close()
			var original func(message.ImmutableMessage) MessageClass
			var classifiedUnderLock bool
			classifier := mockey.Mock(classifyMessage).Origin(&original).To(func(m message.ImmutableMessage) MessageClass {
				// No other goroutine can be flushing during these two Observe calls.
				if b.mu.TryLock() {
					b.mu.Unlock()
				} else {
					classifiedUnderLock = true
				}
				return original(m)
			}).Build()
			defer classifier.UnPatch()
			b.Observe(batch[:1], 11)
			b.Observe(batch, 15) // Ignore the duplicate without shifting the classes.
			require.Equal(t, []MessageClass{MessageClassInsert, MessageClassInsert | MessageClassDelete, MessageClassOther}, b.tailClasses)

			require.False(t, classifiedUnderLock)
			observedCalls := classifier.Times()
			require.Positive(t, observedCalls)
			hot, ok, err := c.TryWindowRangeL1WithFilter(11, 15, filter)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, []message.ImmutableMessage{upsert}, hot)
			got, err := c.WindowAfterWithFilter(t.Context(), 11, 15, filter)
			require.NoError(t, err)
			require.Equal(t, hot, got)

			b.mu.Lock()
			b.maxBytes = 0
			b.mu.Unlock()
			b.Truncate(15)
			b.disk.pending.Wait()
			require.Empty(t, b.tailClasses)
			require.Len(t, b.disk.segments, 1)
			require.Equal(t, tier == "L2", b.disk.segments[0].file != nil)
			got, err = c.WindowAfterWithFilter(t.Context(), 11, 15, filter)
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.Equal(t, upsert.TimeTick(), got[0].TimeTick())
			require.Equal(t, observedCalls, classifier.Times())
		})
	}
	// A partial index must never be applied to a different message range.
	require.Equal(t, []message.ImmutableMessage{upsert}, filterMessagesWithClasses(batch, []MessageClass{MessageClassDelete}, 10, 15, filter))
}

func TestReplicaHandoffIgnoresSubscriptionBarriers(t *testing.T) {
	b := NewBuffer(10)
	defer b.Close()
	c, _, err := b.Pin(true)
	require.NoError(t, err)
	defer c.Close()
	observe := func(tick uint64) message.ImmutableMessage {
		msg := message.NewRecoveryBarrierMessageBuilderV2().WithAllVChannel().
			WithHeader(&message.RecoveryBarrierMessageHeader{}).WithBody(&message.RecoveryBarrierMessageBody{}).
			MustBuildMutable().WithTimeTick(tick).IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tick)))
		b.ObserveRecoveryBarrier(msg, utility.NewTxnBuffer(nil, nil), utility.NewTxnTombstones())
		b.Observe([]message.ImmutableMessage{msg}, tick)
		return msg
	}
	previous := observe(20)
	probe := observe(30)
	_, _, err = c.WaitWriterBarrier(t.Context(), 0, probe)
	require.NoError(t, err)
	_, _, ok := c.TakeTransactions(previous)
	require.False(t, ok)
	txns, tombstones, ok := c.TakeTransactions(probe)
	require.True(t, ok)
	require.NotNil(t, txns)
	require.NotNil(t, tombstones)
	// Only after startup state is transferred can the new writer admit watches.
	next := observe(40)
	_, _, ok = c.TakeTransactions(next)
	require.False(t, ok)
	pair, ok := b.QueryMVCC().ReplicaSnapshot("v", 0)
	require.True(t, ok)
	require.EqualValues(t, 40, pair.TransformingTimetick)
}
