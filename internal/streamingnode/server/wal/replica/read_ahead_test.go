package replica

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func spillMessage(tick uint64) message.ImmutableMessage {
	return message.NewMutableMessageBeforeAppend([]byte("test payload"), map[string]string{"key": "value"}).WithTimeTick(tick).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tick)))
}

func spillTxn(t *testing.T) message.ImmutableTxnMessage {
	t.Helper()
	tx := message.TxnContext{TxnID: 1, Keepalive: message.TxnKeepaliveInfinite}
	begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable().WithTimeTick(11).WithLastConfirmedUseMessageID().WithTxnContext(tx).IntoImmutableMessage(walimplstest.NewTestMessageID(11))
	commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable().WithTimeTick(15).WithLastConfirmed(begin.MessageID()).WithTxnContext(tx).IntoImmutableMessage(walimplstest.NewTestMessageID(15))
	txn, err := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin)).Add(spillMessage(12)).Build(message.MustAsImmutableCommitTxnMessageV2(commit))
	require.NoError(t, err)
	return txn
}

func TestTieredReplicaWindow(t *testing.T) {
	dir := t.TempDir()
	stale := filepath.Join(dir, "seg_00001.wal")
	require.NoError(t, os.WriteFile(stale, nil, 0o600))
	first, txn, last := spillMessage(13), spillTxn(t), spillMessage(16)
	b := NewBuffer(10, WithL1MaxBytes(messageBytes(last)), WithL2Config(dir, 1<<20, 2<<20))
	defer b.Close()
	require.NoFileExists(t, stale)
	b.Observe([]message.ImmutableMessage{first, txn, last}, 16)
	b.disk.pending.Wait()
	require.Equal(t, messageBytes(last), b.memoryBytes)
	require.Len(t, b.disk.segments, 1)
	seg := b.disk.segments[0]
	require.Len(t, seg.blocks, 1)
	c, _, err := b.Pin(false)
	require.NoError(t, err)
	msgs, err := c.Window(t.Context(), 16, "")
	require.NoError(t, err)
	require.Len(t, msgs, 3)
	require.Same(t, last, msgs[2])
	require.Equal(t, first.IntoImmutableMessageProto(), msgs[0].IntoImmutableMessageProto())
	got := msgs[1].(message.ImmutableTxnMessage)
	require.Equal(t, txn.Begin().IntoImmutableMessageProto(), got.Begin().IntoImmutableMessageProto())
	require.Equal(t, txn.Commit().IntoImmutableMessageProto(), got.Commit().IntoImmutableMessageProto())
	require.Equal(t, 1, got.Size())
	require.NoError(t, got.RangeOver(func(m message.ImmutableMessage) error {
		require.EqualValues(t, 15, m.TimeTick())
		require.True(t, m.MessageID().EQ(walimplstest.NewTestMessageID(12)))
		require.Equal(t, first.Payload(), m.Payload())
		return nil
	}))
	msgs, err = c.Window(t.Context(), 14, "")
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = c.Window(ctx, 16, "")
	require.ErrorIs(t, err, context.Canceled)
	c.Close()
	b.TruncateWithID(13, first.MessageID())
	require.FileExists(t, seg.file.Name())
	c, _, err = b.Pin(false)
	require.NoError(t, err)
	msgs, err = c.TakeAvailable(t.Context())
	require.NoError(t, err)
	require.Len(t, msgs, 2)
	b.TruncateWithID(15, txn.MessageID())
	require.NoFileExists(t, seg.file.Name())
	require.Zero(t, b.disk.size)
	b.TruncateWithID(13, first.MessageID())
	require.True(t, b.checkpointID.EQ(txn.MessageID()))
	// Same TimeTick with a larger MessageID advances checkpointID; a smaller ID is ignored.
	larger := walimplstest.NewTestMessageID(100)
	b.TruncateWithID(15, larger)
	require.True(t, b.checkpointID.EQ(larger))
	b.TruncateWithID(15, txn.MessageID())
	require.True(t, b.checkpointID.EQ(larger))
}

type replayLog []message.ImmutableMessage

func (log replayLog) ReadRange(ctx context.Context, id message.MessageID, after, through uint64, vc string) ([]message.ImmutableMessage, error) {
	var result []message.ImmutableMessage
	for _, msg := range log {
		if msg.TimeTick() > after && msg.TimeTick() <= through && (vc == "" || msg.VChannel() == "" || msg.VChannel() == vc) {
			result = append(result, msg)
		}
	}
	return result, ctx.Err()
}

func TestReplicaEvictionJoinsDurableAndCachedTransaction(t *testing.T) {
	log := replayLog{spillMessage(13), spillTxn(t), spillMessage(16), spillMessage(17)}
	tx, err := appendFrame(nil, log[1])
	require.NoError(t, err)
	ordinary, err := appendFrame(nil, log[2])
	require.NoError(t, err)
	capacity := int64(len(tx) + len(ordinary) + 2*prefixSize)
	id := walimplstest.NewTestMessageID(10)
	b := NewBuffer(10, WithCheckpointID(id), WithRangeReader(log), WithL1MaxBytes(0), WithL2Config(t.TempDir(), 1, capacity))
	defer b.Close()
	for _, m := range log[:3] {
		b.Observe([]message.ImmutableMessage{m}, m.TimeTick())
		b.disk.pending.Wait()
	}
	b.maxBytes = messageBytes(log[3])
	b.Observe(log[3:], 17)
	b.disk.pending.Wait()
	require.Len(t, b.disk.segments, 2)
	require.Equal(t, capacity, b.disk.size)
	require.EqualValues(t, 13, b.disk.segments[0].blocks[0].after)
	w, _, err := b.Pin(true)
	require.NoError(t, err)
	defer w.Close()
	// A concurrent checkpoint and an unlocked read must not race file cleanup.
	var original func(replayLog, context.Context, message.MessageID, uint64, uint64, string) ([]message.ImmutableMessage, error)
	patch := mockey.Mock(replayLog.ReadRange).Origin(&original).To(func(l replayLog, ctx context.Context, start message.MessageID, after, end uint64, vc string) ([]message.ImmutableMessage, error) {
		require.True(t, b.mu.TryLock())
		b.mu.Unlock()
		require.True(t, id.EQ(start))
		require.EqualValues(t, 10, after)
		require.EqualValues(t, 13, end)
		b.SetCacheEnabled(false)
		return original(l, ctx, start, after, end, vc)
	}).Build()
	defer patch.UnPatch()
	msgs, err := w.Next(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, patch.Times())
	require.Empty(t, b.disk.segments)
	require.Zero(t, b.memoryBytes)
	require.Len(t, msgs, 4)
	for i, m := range msgs {
		require.Equal(t, log[i].TimeTick(), m.TimeTick())
	}
	require.Equal(t, 1, msgs[1].(message.ImmutableTxnMessage).Size())
}

func TestReplicaSpillFailures(t *testing.T) {
	for _, failure := range []string{"create", "write", "checksum", "short read", "no disk"} {
		t.Run(failure, func(t *testing.T) {
			dir := t.TempDir()
			log := replayLog{spillMessage(11), spillMessage(12)}
			capacity := int64(1 << 20)
			if failure == "no disk" {
				capacity = 0
			}
			if failure == "create" {
				dir = filepath.Join(dir, "file")
				require.NoError(t, os.WriteFile(dir, nil, 0o600))
				dir = filepath.Join(dir, "dir")
			}
			b := NewBuffer(10, WithL1MaxBytes(0), WithL2Config(dir, 512, capacity), WithRangeReader(log), WithCheckpointID(walimplstest.NewTestMessageID(10)))
			defer b.Close()
			b.Observe(log[:1], 11)
			b.disk.pending.Wait()
			if failure == "write" {
				require.NoError(t, b.disk.active.file.Close())
			}
			b.Observe(log[1:], 12)
			b.disk.pending.Wait()
			switch failure {
			case "checksum":
				_, err := b.disk.active.file.WriteAt([]byte{99}, 8)
				require.NoError(t, err)
			case "short read":
				require.NoError(t, b.disk.active.file.Truncate(1))
			}
			c, _, err := b.Pin(true)
			require.NoError(t, err)
			defer c.Close()
			msgs, err := c.TakeAvailable(t.Context())
			require.NoError(t, err)
			require.Len(t, msgs, 2)
			require.Same(t, log[0], msgs[0])
			require.Same(t, log[1], msgs[1])
			require.Zero(t, b.memoryBytes)
		})
	}
}

func TestReplicaCheckpointProtectsPinnedPrefix(t *testing.T) {
	log := replayLog{spillMessage(11), spillMessage(12), spillMessage(13)}
	for _, capacity := range []int64{0, 1} {
		b := NewBuffer(10, WithL1MaxBytes(0), WithL2Config(t.TempDir(), 1, capacity), WithRangeReader(log))
		c, _, err := b.Pin(false)
		require.NoError(t, err)
		b.TruncateWithID(12, log[1].MessageID())
		b.Observe(log[:1], 11)
		b.disk.pending.Wait()
		b.Observe(log[1:2], 12)
		b.disk.pending.Wait()
		b.Observe(log[2:], 13)
		b.disk.pending.Wait()
		require.Len(t, b.disk.segments, 2)
		if capacity == 0 {
			require.Equal(t, messageBytes(log[0])+messageBytes(log[1]), b.memoryBytes)
			require.Zero(t, b.disk.size)
		} else {
			require.Zero(t, b.memoryBytes)
		}
		require.EqualValues(t, 13, b.l1From)
		msgs, err := c.Window(t.Context(), 13, "")
		require.NoError(t, err)
		require.Len(t, msgs, 3)
		for i, m := range msgs {
			require.Equal(t, log[i].TimeTick(), m.TimeTick())
		}
		c.Close()
		require.Empty(t, b.disk.segments)
		require.Zero(t, b.memoryBytes)
		floor, _ := b.Floor()
		require.EqualValues(t, 12, floor)
		b.Close()
	}
}

func TestReplicaReplayRejectsUnsafeGap(t *testing.T) {
	log := replayLog{spillMessage(11), spillMessage(12)}
	b := NewBuffer(10, WithL1MaxBytes(0), WithRangeReader(log))
	defer b.Close()
	c, _, err := b.Pin(true)
	require.NoError(t, err)
	b.Observe(log, 12)
	b.disk.pending.Wait()
	_, err = c.TakeAvailable(t.Context())
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	b.TruncateWithID(10, walimplstest.NewTestMessageID(10))
	// A checkpoint advancing while a verified ReadRange is already in flight
	// must not discard the completed replay result.
	patch := mockey.Mock(replayLog.ReadRange).To(func(l replayLog, ctx context.Context, id message.MessageID, after, through uint64, vc string) ([]message.ImmutableMessage, error) {
		b.TruncateWithID(11, log[0].MessageID())
		return l, nil
	}).Build()
	defer patch.UnPatch()
	replayed, err := c.Window(t.Context(), 12, "")
	require.NoError(t, err)
	require.Equal(t, []message.ImmutableMessage(log), replayed)
	require.EqualValues(t, 10, c.through)
	patch.UnPatch()
	// Now that b.checkpoint (11) is already ahead of after (10), a fresh replay
	// attempt cannot safely start from the newer checkpoint and must fail.
	_, err = c.Next(t.Context())
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.EqualValues(t, 10, c.through)
	_, err = c.TakeAvailable(t.Context())
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	c.Close()
	fresh, _, err := b.Pin(true)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = fresh.TakeAvailable(ctx)
	require.ErrorIs(t, err, context.Canceled)
	msgs, err := fresh.TakeAvailable(t.Context())
	require.NoError(t, err)
	require.Equal(t, []message.ImmutableMessage{log[1]}, msgs)
	fresh.Close()
	_, err = fresh.Window(t.Context(), 12, "")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestRWBufferReleasesDroppedCollectionsWithoutCheckpoint(t *testing.T) {
	dir := t.TempDir()
	b := NewBuffer(0, WithCacheEnabled(false), WithL1MaxBytes(1), WithL2Config(dir, 1, 1))
	defer b.Close()
	writer, _, err := b.Pin(true)
	require.NoError(t, err)
	lagging, _, err := b.Pin(true)
	require.NoError(t, err)
	for i := int64(1); i <= 32; i++ {
		insert := message.NewInsertMessageBuilderV1().WithVChannel("p_1v0").WithHeader(&message.InsertMessageHeader{CollectionId: i}).WithBody(&msgpb.InsertRequest{CollectionID: i, RowData: []*commonpb.Blob{{Value: make([]byte, 1<<20)}}}).MustBuildMutable().WithTimeTick(uint64(2*i - 1)).IntoImmutableMessage(walimplstest.NewTestMessageID(2*i - 1))
		drop := message.NewDropCollectionMessageBuilderV1().WithVChannel("p_1v0").WithHeader(&message.DropCollectionMessageHeader{CollectionId: i}).WithBody(&msgpb.DropCollectionRequest{CollectionID: i}).MustBuildMutable().WithTimeTick(uint64(2 * i)).IntoImmutableMessage(walimplstest.NewTestMessageID(2 * i))
		b.Observe([]message.ImmutableMessage{insert, drop}, uint64(2*i))
		msgs, err := writer.Next(t.Context())
		require.NoError(t, err)
		require.Len(t, msgs, 2)
		if i == 1 {
			require.GreaterOrEqual(t, b.memoryBytes, int64(1<<20))
			lagging.Close()
		}
		require.Zero(t, b.memoryBytes)
		require.Nil(t, b.tail)
		require.Zero(t, b.checkpoint)
		require.Zero(t, b.disk.size)
	}
	writer.Close()
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, files)
	b.SetCacheEnabled(true)
	require.EqualValues(t, 64, b.l1From)
	b.Observe([]message.ImmutableMessage{spillMessage(65)}, 65)
	b.disk.pending.Wait()
	b.SetCacheEnabled(true)
	b.SetCacheEnabled(false)
	require.Zero(t, b.memoryBytes)
}

func TestPromotionUnlinksCacheWhilePinnedLoaderFinishes(t *testing.T) {
	dir := t.TempDir()
	log := replayLog{spillMessage(11), spillMessage(12), spillMessage(13)}
	b := NewBuffer(10, WithL1MaxBytes(0), WithL2Config(dir, 1, 1024), WithRangeReader(log))
	defer b.Close()
	c, _, err := b.Pin(false)
	require.NoError(t, err)
	other, _, err := b.Pin(true)
	require.NoError(t, err)
	for _, m := range log {
		b.Observe([]message.ImmutableMessage{m}, m.TimeTick())
		b.disk.pending.Wait()
	}
	b.TruncateWithID(12, log[1].MessageID())
	b.SetCacheEnabled(false)
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, files)
	require.Zero(t, b.disk.size)
	require.Len(t, c.pinned, 2)
	got, err := c.Window(t.Context(), 11, "")
	require.NoError(t, err)
	require.Len(t, got, 1)
	got, err = other.TakeAvailable(t.Context())
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.Empty(t, other.pinned)
	c.Close()
	other.Close()
	b.SetCacheEnabled(true)
	b.Observe([]message.ImmutableMessage{spillMessage(14)}, 14)
	b.disk.pending.Wait()
	query, _, err := b.Pin(false)
	require.NoError(t, err)
	defer query.Close()
	window, err := query.Window(t.Context(), 14, "")
	require.NoError(t, err)
	require.Len(t, window, 2)
	require.EqualValues(t, 13, window[0].TimeTick())
	require.EqualValues(t, 14, window[1].TimeTick())
}

func TestReplicaFailedSegmentRemovalReleasesHandle(t *testing.T) {
	dir := t.TempDir()
	b := NewBuffer(10, WithL1MaxBytes(0), WithL2Config(dir, 1024, 4096))
	defer b.Close()
	b.Observe([]message.ImmutableMessage{spillMessage(11)}, 11)
	b.disk.pending.Wait()
	seg := b.disk.active
	// A conflicting directory must not be recursively removed during cleanup.
	name := seg.file.Name()
	require.NoError(t, os.Remove(name))
	child := filepath.Join(name, "other")
	require.NoError(t, os.MkdirAll(child, 0o700))
	b.Truncate(11)
	require.DirExists(t, child)
	require.Empty(t, b.disk.segments)
	_, err := seg.file.Stat()
	require.ErrorIs(t, err, os.ErrClosed)
}

func TestSpillCodecRejectsIncompleteTransaction(t *testing.T) {
	txn := spillTxn(t)
	defer mockey.Mock(mockey.GetMethod(txn, "RangeOver")).Return(io.ErrUnexpectedEOF).Build().UnPatch()
	frame, err := appendFrame(nil, txn)
	require.Nil(t, frame)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestSpillCodecRejectsMalformedFrames(t *testing.T) {
	txn := spillTxn(t)
	frame, err := appendFrame(nil, txn)
	require.NoError(t, err)
	for size := 0; size < len(frame); size++ {
		short := frame[:size]
		_, err = decodeFrame(short)
		require.Error(t, err)
	}
	ordinary, err := appendFrame(nil, spillMessage(11))
	require.NoError(t, err)
	for _, kind := range []byte{1, 2} {
		ordinary[0] = kind
		_, err = decodeFrame(ordinary)
		require.Error(t, err)
	}
}

func TestSpillReadSurvivesConcurrentTruncation(t *testing.T) {
	b := NewBuffer(10, WithL1MaxBytes(0), WithL2Config(t.TempDir(), 1024, 4096))
	defer b.Close()
	b.Observe([]message.ImmutableMessage{spillMessage(11)}, 11)
	b.disk.pending.Wait()
	c, _, err := b.Pin(false)
	require.NoError(t, err)
	seg := b.disk.active
	var original func(diskRead, context.Context) ([]message.ImmutableMessage, error)
	patch := mockey.Mock(diskRead.read).Origin(&original).To(func(r diskRead, ctx context.Context) ([]message.ImmutableMessage, error) {
		b.TruncateWithID(11, walimplstest.NewTestMessageID(11))
		c.Close()
		require.NoFileExists(t, seg.file.Name())
		result, err := original(r, ctx)
		require.NoError(t, err)
		require.Len(t, result, 1)
		return result, nil
	}).Build()
	defer patch.UnPatch()
	_, err = c.Window(t.Context(), 11, "")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Zero(t, seg.refs.Load())
}

func TestReplicaReplayUsesPrefixLastConfirmedAnchor(t *testing.T) {
	// Prefix block (10, 20] ends at tick=20 with LastConfirmedMessageID=18 > checkpointID=10.
	// When suffix block (20, 30] fails CRC and falls back to L3, replay for (20, 30] must
	// start at 18 instead of rescanning from global checkpointID=10.
	m20 := message.NewMutableMessageBeforeAppend([]byte("p20"), map[string]string{"k": "v"}).
		WithTimeTick(20).WithLastConfirmed(walimplstest.NewTestMessageID(18)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(20))
	m30 := spillMessage(30)
	log := replayLog{m20, m30}
	cpID := walimplstest.NewTestMessageID(10)
	b := NewBuffer(10, WithCheckpointID(cpID), WithRangeReader(log), WithL1MaxBytes(0), WithL2Config(t.TempDir(), 1, 1<<20))
	defer b.Close()
	b.Observe([]message.ImmutableMessage{m20}, 20)
	b.disk.pending.Wait()
	b.Observe([]message.ImmutableMessage{m30}, 30)
	b.disk.pending.Wait()
	require.Len(t, b.disk.segments, 2)
	_, err := b.disk.segments[1].file.WriteAt([]byte{0xff}, 8)
	require.NoError(t, err)

	var seenStart message.MessageID
	var original func(replayLog, context.Context, message.MessageID, uint64, uint64, string) ([]message.ImmutableMessage, error)
	patch := mockey.Mock(replayLog.ReadRange).Origin(&original).To(func(l replayLog, ctx context.Context, start message.MessageID, after, end uint64, vc string) ([]message.ImmutableMessage, error) {
		seenStart = start
		require.EqualValues(t, 20, after)
		require.EqualValues(t, 30, end)
		return original(l, ctx, start, after, end, vc)
	}).Build()
	defer patch.UnPatch()

	c, _, err := b.Pin(false)
	require.NoError(t, err)
	defer c.Close()
	got, err := c.Window(t.Context(), 30, "")
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.EqualValues(t, 20, got[0].TimeTick())
	require.EqualValues(t, 30, got[1].TimeTick())
	require.Equal(t, 1, patch.Times())
	require.True(t, seenStart.EQ(walimplstest.NewTestMessageID(18)))
}

func TestPromotionBoundsTailWhileROCaptureBlocked(t *testing.T) {
	// 1. Block an RO capture inside Window (L3 ReadRange).
	// 2. Promote (SetCacheEnabled(false)) with a writer cursor draining inserts.
	// 3. Observe & drain several memory capacities of inserts through writer.
	// 4. Verify retained memoryBytes stays <= maxBytes BEFORE unblocking RO capture.
	m11 := spillMessage(11)
	entered, release := make(chan struct{}), make(chan struct{})
	log := replayLog{m11}
	var blocked atomic.Bool
	patch := mockey.Mock(replayLog.ReadRange).To(func(l replayLog, ctx context.Context, _ message.MessageID, after, end uint64, _ string) ([]message.ImmutableMessage, error) {
		if blocked.CompareAndSwap(false, true) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return []message.ImmutableMessage{m11}, nil
	}).Build()
	defer patch.UnPatch()

	limit := int64(1 << 20)
	b := NewBuffer(10,
		WithCheckpointID(walimplstest.NewTestMessageID(10)),
		WithRangeReader(log),
		WithL1MaxBytes(0),
	)
	defer b.Close()
	b.Observe([]message.ImmutableMessage{m11}, 11)

	ro, _, err := b.Pin(false)
	require.NoError(t, err)
	defer ro.Close()

	windowDone := make(chan error, 1)
	go func() {
		_, err := ro.Window(t.Context(), 11, "")
		windowDone <- err
	}()
	<-entered

	// Promote with a 1 MiB L1 cap while RO capture is still blocked in Window.
	b.mu.Lock()
	b.maxBytes = limit
	b.mu.Unlock()
	writer, _, err := b.Pin(true)
	require.NoError(t, err)
	defer writer.Close()
	_, err = writer.TakeAvailable(t.Context())
	require.NoError(t, err)
	b.SetCacheEnabled(false)

	// Drain 8x limit (8 MiB) through the writer cursor while ro is still blocked.
	for i := int64(1); i <= 8; i++ {
		tt := uint64(11 + i)
		insert := message.NewInsertMessageBuilderV1().WithVChannel("p_1v0").
			WithHeader(&message.InsertMessageHeader{CollectionId: i}).
			WithBody(&msgpb.InsertRequest{CollectionID: i, RowData: []*commonpb.Blob{{Value: make([]byte, limit)}}}).
			MustBuildMutable().WithTimeTick(tt).IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
		b.Observe([]message.ImmutableMessage{insert}, tt)
		msgs, err := writer.Next(t.Context())
		require.NoError(t, err)
		require.Len(t, msgs, 1)
	}

	b.mu.Lock()
	retained := b.memoryBytes
	b.mu.Unlock()
	require.LessOrEqual(t, retained, limit)

	close(release)
	require.NoError(t, <-windowDone)
}

func TestPromotionDoesNotDuplicateHeldSegments(t *testing.T) {
	// Create a held segment (file == nil) inside (floor, checkpoint] while a cursor
	// is pinned, then promote via SetCacheEnabled(false). The held segment must stay
	// only in b.disk.segments (never also copied into c.pinned) so Window returns
	// every message exactly once.
	m11, m12 := spillMessage(11), spillMessage(12)
	b := NewBuffer(10, WithL1MaxBytes(0), WithCheckpointID(walimplstest.NewTestMessageID(10)))
	defer b.Close()

	c, _, err := b.Pin(false)
	require.NoError(t, err)
	defer c.Close()

	b.TruncateWithID(12, m12.MessageID())
	b.Observe([]message.ImmutableMessage{m11, m12}, 12)
	require.Len(t, b.disk.segments, 1)
	require.Nil(t, b.disk.segments[0].file)

	b.SetCacheEnabled(false)
	require.Empty(t, c.pinned)
	require.Len(t, b.disk.segments, 1)

	got, err := c.Window(t.Context(), 12, "")
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.EqualValues(t, 11, got[0].TimeTick())
	require.EqualValues(t, 12, got[1].TimeTick())
}
