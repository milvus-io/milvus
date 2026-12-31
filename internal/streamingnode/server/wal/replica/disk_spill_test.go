package replica

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func flushBatch(b *Buffer, msgs ...message.ImmutableMessage) {
	b.Observe(msgs, msgs[len(msgs)-1].TimeTick())
	b.disk.pending.Wait()
}

func TestReplicaFlushingVisibilityAndOverflow(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var write func(*diskSpillStore, *diskSegment, spillBatch, []byte) (*diskSegment, blockIndex, []byte, error)
	defer mockey.Mock((*diskSpillStore).writeBlock).Origin(&write).To(func(d *diskSpillStore, s *diskSegment, batch spillBatch, data []byte) (*diskSegment, blockIndex, []byte, error) {
		once.Do(func() { close(started); <-release })
		return write(d, s, batch, data)
	}).Build().UnPatch()
	log := replayLog{typedRecord(11, "v", message.MessageTypeInsert), blockMessage(12, "other", nil), spillMessage(13), blockMessage(14, "v", nil)}
	b := NewBuffer(10, WithRangeReader(log), WithL1MaxBytes(0), WithL2Config(t.TempDir(), 1<<20, 2<<20))
	defer b.Close()
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	c, _, err := b.Pin(false)
	require.NoError(t, err)
	defer c.Close()
	b.TruncateWithID(13, log[2].MessageID())
	b.Observe(log[:1], 11)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("flush did not start")
	}
	for _, m := range log[1:] {
		b.Observe([]message.ImmutableMessage{m}, m.TimeTick())
	}
	require.Len(t, b.disk.flushing, 2)
	require.Len(t, b.disk.segments, 1)
	require.Same(t, log[2], b.disk.segments[0].held[0])
	for _, pending := range []bool{true, false} {
		if !pending {
			resume()
			b.disk.pending.Wait()
		}
		filtered, err := c.WindowAfterWithFilter(t.Context(), 10, 14, WindowFilter{
			VChannel: "v", ExactVChannel: true, Classes: MessageClassInsert,
		})
		require.NoError(t, err)
		require.Len(t, filtered, 1)
		require.EqualValues(t, 11, filtered[0].TimeTick())
		got, err := c.Window(t.Context(), 14, "v")
		require.NoError(t, err)
		require.Len(t, got, 3)
		for i, tick := range []uint64{11, 13, 14} {
			require.Equal(t, tick, got[i].TimeTick())
		}
	}
	require.Empty(t, b.disk.flushing)
	c.Close()
	require.Empty(t, b.disk.segments)
}

func TestReplicaBudgetAcrossChannels(t *testing.T) {
	frame, err := appendFrame(nil, spillMessage(11))
	require.NoError(t, err)
	unit := int64(len(frame) + prefixSize)
	budget := NewDiskBudget(2 * unit)
	open := func() *Buffer {
		b := NewBuffer(10, WithL1MaxBytes(0), WithDiskBudget(t.TempDir(), 1, budget))
		t.Cleanup(b.Close)
		return b
	}
	a, b := open(), open()
	flushBatch(a, spillMessage(11))
	old := a.disk.segments[0].file.Name()
	flushBatch(b, spillMessage(11))
	c, _, err := b.Pin(false)
	require.NoError(t, err)
	defer c.Close()
	b.TruncateWithID(11, walimplstest.NewTestMessageID(11))
	flushBatch(a, spillMessage(12))
	require.NoFileExists(t, old)
	require.Len(t, a.disk.segments, 1)
	require.Equal(t, 2*unit, budget.used)
	flushBatch(a, spillMessage(13))
	require.Len(t, a.disk.segments, 1)
	require.EqualValues(t, 13, a.disk.segments[0].through)
	require.Len(t, b.disk.segments, 1)
	require.FileExists(t, b.disk.segments[0].file.Name())
	c.Close()
	require.Equal(t, unit, budget.used)
	a.TruncateWithID(13, walimplstest.NewTestMessageID(13))
	require.Zero(t, budget.used)
	flushBatch(a, spillMessage(14))
	a.SetCacheEnabled(false)
	require.Zero(t, budget.used)
	a.SetCacheEnabled(true)
	flushBatch(a, spillMessage(15))
	a.Close()
	require.Zero(t, budget.used)
	require.Zero(t, budget.fifo.Len())
}

func TestReplicaBudgetRechecksSegmentStraddlingCheckpoint(t *testing.T) {
	budget := NewDiskBudget(1)
	b := NewBuffer(10, WithL1MaxBytes(0), WithDiskBudget(t.TempDir(), 1024, budget))
	defer b.Close()
	c, _, err := b.Pin(false)
	require.NoError(t, err)
	b.TruncateWithID(11, walimplstest.NewTestMessageID(11))
	flushBatch(b, spillMessage(11), spillMessage(12))
	require.Greater(t, budget.used, budget.capacity)
	require.Len(t, b.disk.segments, 1)
	name := b.disk.segments[0].file.Name()
	c.Close()
	require.NoFileExists(t, name)
	require.Zero(t, budget.used)
}

func TestReplicaConcurrentDiskBudget(t *testing.T) {
	budget := NewDiskBudget(256)
	var wg sync.WaitGroup
	for range 5 {
		b := NewBuffer(0, WithL1MaxBytes(0), WithDiskBudget(t.TempDir(), 160, budget))
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer b.Close()
			for n := uint64(1); n < 25; n++ {
				b.Observe([]message.ImmutableMessage{spillMessage(n)}, n)
				if n%2 == 0 {
					b.disk.pending.Wait()
				}
				if n%3 == 0 {
					b.Truncate(n - 1)
				}
				if n%7 == 0 {
					b.SetCacheEnabled(false)
					b.SetCacheEnabled(true)
				}
			}
		}()
	}
	wg.Wait()
	require.Zero(t, budget.used)
	require.Zero(t, budget.fifo.Len())
}

func TestReplicaBlockFilterAndBufferOwnership(t *testing.T) {
	b := NewBuffer(0, WithL1MaxBytes(0), WithL2Config(t.TempDir(), 64<<20, 128<<20))
	defer b.Close()
	var msgs []message.ImmutableMessage
	for i := 1; i <= 65; i++ {
		msgs = append(msgs, blockMessage(uint64(i), "v"+strconv.Itoa(i), []byte{byte(i)}))
	}
	flushBatch(b, msgs...)
	flushBatch(b, blockMessage(66, "other", []byte{66}))
	flushBatch(b, spillMessage(67), blockMessage(68, "v65", []byte{68}))
	seg := b.disk.active
	require.Len(t, seg.blocks, 3)
	require.Len(t, seg.blocks[0].extraVC, 1)
	require.EqualValues(t, ^uint64(0), seg.blocks[0].vcMask)
	require.True(t, seg.blocks[2].hasGlobal)
	// An unrelated corrupt block must not even be read. A CRC failure
	// would surface as an unsafe replay because there is no RangeReader.
	_, err := seg.file.WriteAt([]byte{255}, seg.blocks[1].offset)
	require.NoError(t, err)
	c, _, err := b.Pin(false)
	require.NoError(t, err)
	defer c.Close()
	for _, vc := range []string{"v1", "v64", "v65", "missing"} {
		got, err := c.Window(t.Context(), 68, vc)
		require.NoError(t, err)
		expected := filterMessages(append(msgs, spillMessage(67), blockMessage(68, "v65", []byte{68})), 0, 68, vc)
		require.Len(t, got, len(expected))
		for i, m := range got {
			require.Equal(t, expected[i].TimeTick(), m.TimeTick())
			require.Equal(t, expected[i].Payload(), m.Payload())
		}
	}
	_, err = c.Window(t.Context(), 68, "other")
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	b.maxBytes = 1 << 20
	b.Observe([]message.ImmutableMessage{blockMessage(69, "v65", nil), blockMessage(70, "other", nil)}, 70)
	got, err := c.Window(t.Context(), 70, "v65")
	require.NoError(t, err)
	require.EqualValues(t, 69, got[len(got)-1].TimeTick())
}

func TestReplicaSingleReplayForDisjointGaps(t *testing.T) {
	for _, corrupt := range []bool{true, false} {
		log := replayLog{spillMessage(11), blockMessage(12, "other", nil), blockMessage(13, "v", nil), spillMessage(14)}
		b := NewBuffer(10, WithL1MaxBytes(0), WithCheckpointID(walimplstest.NewTestMessageID(10)), WithRangeReader(log), WithL2Config(t.TempDir(), 1, 1024))
		for _, m := range log {
			flushBatch(b, m)
		}
		drop := func(s *diskSegment) { b.disk.detach(s); s.remove() }
		drop(b.disk.segments[0])
		if corrupt {
			_, err := b.disk.segments[1].file.WriteAt([]byte{255}, 0)
			require.NoError(t, err)
		} else {
			drop(b.disk.segments[1])
		}
		c, _, err := b.Pin(false)
		require.NoError(t, err)
		var original func(replayLog, context.Context, message.MessageID, uint64, uint64, string) ([]message.ImmutableMessage, error)
		patch := mockey.Mock(replayLog.ReadRange).Origin(&original).To(func(l replayLog, ctx context.Context, id message.MessageID, after, end uint64, vc string) ([]message.ImmutableMessage, error) {
			require.EqualValues(t, 10, after)
			require.EqualValues(t, 14, end)
			require.Equal(t, "v", vc)
			return original(l, ctx, id, after, end, vc)
		}).Build()
		got, err := c.Window(t.Context(), 14, "v")
		calls := patch.Times()
		patch.UnPatch()
		require.NoError(t, err)
		require.Equal(t, 1, calls)
		require.Equal(t, []message.ImmutableMessage{log[0], log[2], log[3]}, got)
		c.Close()
		b.Close()
	}
}

func TestReplicaOversizedBlockAndMalformedLengths(t *testing.T) {
	b := NewBuffer(0, WithL1MaxBytes(0), WithL2Config(t.TempDir(), 8<<20, 32<<20))
	defer b.Close()
	flushBatch(b, spillMessage(1), blockMessage(2, "v", make([]byte, 9<<20)))
	require.Len(t, b.disk.segments, 2)
	require.Nil(t, b.disk.active)
	c, _, err := b.Pin(false)
	require.NoError(t, err)
	defer c.Close()
	got, err := c.Window(t.Context(), 2, "")
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Len(t, got[1].Payload(), 9<<20)
	seg := b.disk.segments[0]
	r := diskRead{seg: seg, blockIndex: seg.blocks[0]}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = r.read(ctx)
	require.ErrorIs(t, err, context.Canceled)
	data := make([]byte, prefixSize)
	binary.LittleEndian.PutUint64(data, 1)
	for _, n := range []uint32{0, 1, 2} {
		binary.LittleEndian.PutUint32(data[12:], n)
		_, err = seg.file.WriteAt(data, 0)
		require.NoError(t, err)
		r.length = prefixSize
		if n == 2 {
			r.length--
		}
		r.crc32c = crc32.Checksum(data[:r.length], spillCRC)
		_, err = r.read(t.Context())
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
}

func TestReplicaBlockPreservesConfirmationAtSameTick(t *testing.T) {
	confirm := spillMessage(11)
	b := NewBuffer(10, WithL1MaxBytes(messageBytes(confirm)), WithL2Config(t.TempDir(), 1024, 4096))
	defer b.Close()
	flushBatch(b, blockMessage(11, "v", []byte("row")), confirm)
	require.Empty(t, b.tail)
	c, _, err := b.Pin(false)
	require.NoError(t, err)
	defer c.Close()
	got, err := c.Window(t.Context(), 11, "v")
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, "v", got[0].VChannel())
	require.Empty(t, got[1].VChannel())
}

func TestReplicaProtectStraddlingCheckpointAndParentCleanup(t *testing.T) {
	// Disk disabled: a straddling batch (10, 25] with checkpoint=20 must cover
	// through 20 so L3 replay starts at checkpoint=20 instead of failing at 15.
	m15, m25 := blockMessage(15, "v", []byte("a")), blockMessage(25, "v", []byte("b"))
	log := replayLog{m25}
	b := NewBuffer(10, WithL1MaxBytes(0), WithCheckpointID(walimplstest.NewTestMessageID(10)), WithRangeReader(log))
	defer b.Close()
	c, _, err := b.Pin(false)
	require.NoError(t, err)
	defer c.Close()
	b.TruncateWithID(20, walimplstest.NewTestMessageID(20))
	b.Observe([]message.ImmutableMessage{m15, m25}, 25)
	require.Equal(t, messageBytes(m15), b.memoryBytes)
	got, err := c.Window(t.Context(), 25, "v")
	require.NoError(t, err)
	require.Equal(t, []message.ImmutableMessage{m15, m25}, got)
	c.Close()
	require.Zero(t, b.memoryBytes)

	// Closing a buffer with held fallback segments still returns memoryBytes to zero.
	bHeld := NewBuffer(10, WithL1MaxBytes(messageBytes(m15)))
	pinHeld, _, err := bHeld.Pin(false)
	require.NoError(t, err)
	bHeld.TruncateWithID(20, walimplstest.NewTestMessageID(20))
	bHeld.Observe([]message.ImmutableMessage{m15, m25}, 25)
	require.Equal(t, messageBytes(m15), bHeld.memoryBytes)
	bHeld.Close()
	require.Zero(t, bHeld.memoryBytes)
	pinHeld.Close()

	// Closing the last replica removes both the replica directory and empty pchannel parent.
	parent := filepath.Join(t.TempDir(), "pchannel")
	dir := filepath.Join(parent, "42")
	b2 := NewBuffer(0, WithL1MaxBytes(0), WithL2Config(dir, 1024, 4096))
	flushBatch(b2, spillMessage(1))
	_, err = os.Stat(dir)
	require.NoError(t, err)
	b2.Close()
	_, err = os.Stat(dir)
	require.True(t, os.IsNotExist(err))
	_, err = os.Stat(parent)
	require.True(t, os.IsNotExist(err))
}

func TestReplicaEvictionProtectsSparseBlockStraddlingCheckpoint(t *testing.T) {
	// Cursor holds floor=10 while checkpoint=20. S1 covers (10, 15], no messages
	// exist in (15, 24], and S2 covers (15, 25] (after=15 < checkpoint=20, first=25 > 20).
	// Under disk budget pressure, evicting S2 would leave a gap starting at 15 < 20
	// that replay() rejects. Protecting by block lower bound (after < checkpoint) keeps S2.
	m15, m25, m30 := spillMessage(15), spillMessage(25), spillMessage(30)
	log := replayLog{m15, m25, m30}
	b := NewBuffer(10, WithL1MaxBytes(0), WithL2Config(t.TempDir(), 1, 1), WithRangeReader(log))
	defer b.Close()
	c, _, err := b.Pin(false)
	require.NoError(t, err)
	defer c.Close()

	b.TruncateWithID(20, walimplstest.NewTestMessageID(20))
	flushBatch(b, m15)
	flushBatch(b, m25)
	flushBatch(b, m30)
	// S1 (10,15] and S2 (15,25] both have after < 20 and must be protected; S3 (25,30] may evict.
	require.GreaterOrEqual(t, len(b.disk.segments), 2)
	require.EqualValues(t, 15, b.disk.segments[1].after())
	require.EqualValues(t, 25, b.disk.segments[1].through)

	got, err := c.Window(t.Context(), 30, "")
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.EqualValues(t, 15, got[0].TimeTick())
	require.EqualValues(t, 25, got[1].TimeTick())
	require.EqualValues(t, 30, got[2].TimeTick())
}

func TestDiskBudgetHoldsUsedUntilReaderReleases(t *testing.T) {
	budget := NewDiskBudget(1 << 20)
	b := NewBuffer(10, WithL1MaxBytes(0), WithDiskBudget(t.TempDir(), 1024, budget))
	defer b.Close()
	flushBatch(b, spillMessage(11))
	require.Greater(t, budget.used, int64(0))
	charged := budget.used

	c, _, err := b.Pin(false)
	require.NoError(t, err)
	defer c.Close()

	entered, release := make(chan struct{}), make(chan struct{})
	var original func(diskRead, context.Context) ([]message.ImmutableMessage, error)
	patch := mockey.Mock(diskRead.read).Origin(&original).To(func(r diskRead, ctx context.Context) ([]message.ImmutableMessage, error) {
		close(entered)
		<-release
		return original(r, ctx)
	}).Build()
	defer patch.UnPatch()

	done := make(chan error, 1)
	go func() {
		_, err := c.Window(t.Context(), 11, "")
		done <- err
	}()
	<-entered

	// Retire and unlink the segment while the cold reader still holds an open fd ref.
	c.Close()
	b.TruncateWithID(11, walimplstest.NewTestMessageID(11))
	require.Empty(t, b.disk.segments)
	// DiskBudget.used must keep accounting for the unlinked file until refs drops to 0.
	budget.mu.Lock()
	usedWhileOpen := budget.used
	budget.mu.Unlock()
	require.Equal(t, charged, usedWhileOpen)

	close(release)
	require.ErrorIs(t, <-done, io.ErrUnexpectedEOF)
	budget.mu.Lock()
	usedAfterRelease := budget.used
	pendingAfterRelease := budget.pendingRelease
	budget.mu.Unlock()
	require.Zero(t, usedAfterRelease)
	require.Zero(t, pendingAfterRelease)
}

func TestDiskBudgetEvictPreservesHealthySegmentsWhenOldestInUse(t *testing.T) {
	frame, err := appendFrame(nil, spillMessage(11))
	require.NoError(t, err)
	unit := int64(len(frame) + prefixSize)
	budget := NewDiskBudget(2 * unit)
	b := NewBuffer(10, WithL1MaxBytes(0), WithDiskBudget(t.TempDir(), 1, budget))
	defer b.Close()

	// Write S1 (11) and S2 (12): total 2*unit == capacity.
	flushBatch(b, spillMessage(11))
	flushBatch(b, spillMessage(12))
	require.Len(t, b.disk.segments, 2)
	s1, s2 := b.disk.segments[0], b.disk.segments[1]

	// Hold an active cold reader ref on S1 (oldest in FIFO).
	s1.refs.Add(1)
	defer s1.release()

	// Writing S3 (13) exceeds capacity by 1*unit: evict() must detach ONLY S1
	// (recording pendingRelease) and preserve healthy S2 and S3 intact.
	flushBatch(b, spillMessage(13))
	require.Len(t, b.disk.segments, 2)
	require.Same(t, s2, b.disk.segments[0])
	require.FileExists(t, s2.file.Name())
	require.FileExists(t, b.disk.segments[1].file.Name())
	budget.mu.Lock()
	require.Equal(t, 3*unit, budget.used)
	require.Equal(t, unit, budget.pendingRelease)
	budget.mu.Unlock()

	// Releasing S1's reader ref clears pendingRelease and drops used to 2*unit.
	s1.release()
	// Avoid double release in defer.
	s1.refs.Add(1)
	budget.mu.Lock()
	require.Equal(t, 2*unit, budget.used)
	require.Zero(t, budget.pendingRelease)
	budget.mu.Unlock()
}

func TestStopSpillConcurrentTruncateNoPanic(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var write func(*diskSpillStore, *diskSegment, spillBatch, []byte) (*diskSegment, blockIndex, []byte, error)
	defer mockey.Mock((*diskSpillStore).writeBlock).Origin(&write).To(func(d *diskSpillStore, s *diskSegment, batch spillBatch, data []byte) (*diskSegment, blockIndex, []byte, error) {
		once.Do(func() {
			close(started)
			<-release
		})
		return write(d, s, batch, data)
	}).Build().UnPatch()

	b := NewBuffer(10, WithL1MaxBytes(0), WithL2Config(t.TempDir(), 1<<20, 4<<20))
	defer b.Close()
	c, _, err := b.Pin(false)
	require.NoError(t, err)
	defer c.Close()

	// Kick off an async spill that blocks inside writeBlock.
	b.Observe([]message.ImmutableMessage{spillMessage(11)}, 11)
	<-started

	// Start SetCacheEnabled(false) which closes d.queue and waits on d.pending.Wait().
	stopDone := make(chan struct{})
	go func() {
		b.SetCacheEnabled(false)
		close(stopDone)
	}()
	// Wait until stopSpillLocked has cleared d.queue under b.mu.
	require.Eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.disk.queue == nil
	}, time.Second, time.Millisecond)

	// Inject a tail message > maxBytes and trigger truncateLocked via TruncateWithID
	// while stopSpillLocked is blocked on d.pending.Wait(). Must not panic on closed channel.
	b.mu.Lock()
	m12 := spillMessage(12)
	b.tail = append(b.tail, m12)
	b.memoryBytes += messageBytes(m12)
	b.through = 12
	b.mu.Unlock()
	b.TruncateWithID(12, m12.MessageID())

	close(release)
	<-stopDone
}

// A type-only record deliberately has no decodable body or specialized header.
func typedRecord(tick uint64, vc string, kind message.MessageType) message.ImmutableMessage {
	return message.NewMutableMessageBeforeAppend(nil, map[string]string{"_vc": vc, "_t": strconv.Itoa(int(kind))}).
		WithTimeTick(tick).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tick)))
}

func TestSpillMessageClasses(t *testing.T) {
	for class, kinds := range map[MessageClass][]message.MessageType{
		MessageClassVChannelDDL: {
			message.MessageTypeCreateCollection, message.MessageTypeAlterCollection,
			message.MessageTypeDropCollection, message.MessageTypeSchemaChange, message.MessageTypeRestoreSnapshot,
			message.MessageTypeCreatePartition, message.MessageTypeDropPartition,
		},
		MessageClassCreateSegment:               {message.MessageTypeCreateSegment},
		MessageClassInsert:                      {message.MessageTypeInsert},
		MessageClassDelete:                      {message.MessageTypeDelete},
		MessageClassInsert | MessageClassDelete: {message.MessageTypeUpsert}, // malformed header
		MessageClassOther: {
			message.MessageTypeTimeTick, message.MessageTypeFlush, message.MessageTypeFlushAll,
			message.MessageTypeManualFlush, message.MessageTypeAlterWAL, message.MessageTypeRecoveryBarrier,
			message.MessageTypeTruncateCollection, message.MessageTypeTxn, message.MessageTypeUnknown,
		},
	} {
		for _, kind := range kinds {
			require.Equal(t, class, classifyMessage(typedRecord(12, "v1", kind)), "kind %v", kind)
		}
	}
	upsert := func(rows uint64) message.ImmutableMessage {
		return message.NewUpsertMessageBuilderV2().WithVChannel("v1").
			WithHeader(&message.UpsertMessageHeader{DeleteRows: rows}).WithBody(&message.UpsertMessageBody{}).
			MustBuildMutable().WithTimeTick(13).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(13))
	}
	require.Equal(t, MessageClassInsert, classifyMessage(upsert(0)))
	require.Equal(t, MessageClassInsert|MessageClassDelete, classifyMessage(upsert(1)))
	for _, tc := range []struct {
		want MessageClass
		body []message.ImmutableMessage
	}{
		{MessageClassOther, nil},
		{MessageClassInsert, []message.ImmutableMessage{typedRecord(12, "v1", message.MessageTypeInsert)}},
		{MessageClassDelete, []message.ImmutableMessage{typedRecord(12, "v1", message.MessageTypeDelete)}},
		{MessageClassInsert, []message.ImmutableMessage{upsert(0)}},
		{MessageClassInsert | MessageClassDelete, []message.ImmutableMessage{upsert(1)}},
		{MessageClassInsert | MessageClassDelete, []message.ImmutableMessage{typedRecord(12, "v1", message.MessageTypeDelete), upsert(0)}},
	} {
		sample := spillTxn(t)
		builder := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(sample.Begin()))
		for _, body := range tc.body {
			builder.Add(body)
		}
		txn, err := builder.Build(message.MustAsImmutableCommitTxnMessageV2(sample.Commit()))
		require.NoError(t, err)
		require.Equal(t, tc.want, classifyMessage(txn))
	}
}

func TestFilteredSpillSkipsCorruption(t *testing.T) {
	b := NewBuffer(0, WithL1MaxBytes(0), WithL2Config(t.TempDir(), 64<<20, 128<<20))
	defer b.Close()
	var batch []message.ImmutableMessage
	for i := 1; i <= 65; i++ {
		batch = append(batch, typedRecord(uint64(i), "v"+strconv.Itoa(i), message.MessageTypeInsert))
	}
	flushBatch(b, append(batch, typedRecord(66, "", message.MessageTypeTimeTick))...)
	flushBatch(b, typedRecord(67, "v65", message.MessageTypeInsert), typedRecord(68, "v1", message.MessageTypeCreateSegment),
		typedRecord(69, "v1", message.MessageTypeCreateCollection), typedRecord(70, "", message.MessageTypeTimeTick))
	flushBatch(b, typedRecord(71, "v65", message.MessageTypeInsert), typedRecord(72, "v65", message.MessageTypeCreateSegment),
		typedRecord(73, "v65", message.MessageTypeCreatePartition))
	seg := b.disk.active
	require.Len(t, seg.blocks, 3)
	for _, idx := range seg.blocks[:2] {
		_, err := seg.file.WriteAt([]byte{255}, idx.offset)
		require.NoError(t, err)
	}
	// Give the mixed block a valid CRC but an invalid Insert frame.
	idx := &seg.blocks[2]
	data := make([]byte, idx.length)
	_, err := seg.file.ReadAt(data, idx.offset)
	require.NoError(t, err)
	data[prefixSize] = 255
	idx.crc32c = crc32.Checksum(data, spillCRC)
	_, err = seg.file.WriteAt(data, idx.offset)
	require.NoError(t, err)
	c, _, err := b.Pin(false)
	require.NoError(t, err)
	defer c.Close()
	for class, tick := range map[MessageClass]uint64{MessageClassVChannelDDL: 73, MessageClassCreateSegment: 72} {
		filter := WindowFilter{VChannel: "v65", ExactVChannel: true, Classes: class}
		got, err := c.WindowAfterWithFilter(t.Context(), 0, 73, filter)
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, tick, got[0].TimeTick())
	}
	for _, after := range []uint64{0, 66, 70} {
		_, err = c.WindowAfter(t.Context(), after, 73, "v65")
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	}
}

type replicaTestAESBox struct{ key []byte }

func (b replicaTestAESBox) Encrypt(plain []byte) ([]byte, error) {
	block, err := aes.NewCipher(b.key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	return gcm.Seal(nonce, nonce, plain, nil), nil
}

func (b replicaTestAESBox) Decrypt(ciphertext []byte) ([]byte, error) {
	block, err := aes.NewCipher(b.key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	ns := gcm.NonceSize()
	return gcm.Open(nil, ciphertext[:ns], ciphertext[ns:], nil)
}

type replicaTestCipher struct{ box replicaTestAESBox }

func (c *replicaTestCipher) Init(map[string]string) error { return nil }
func (c *replicaTestCipher) GetEncryptor(int64, int64) (hook.Encryptor, []byte, error) {
	return c.box, []byte("sk"), nil
}

func (c *replicaTestCipher) GetDecryptor(int64, int64, []byte) (hook.Decryptor, error) {
	return c.box, nil
}
func (c *replicaTestCipher) GetUnsafeKey(int64, int64) []byte { return c.box.key }

func TestCMEKSpillSkipsPlaintextAndSpillsCiphertext(t *testing.T) {
	message.SwapCipherForTest(t, &replicaTestCipher{box: replicaTestAESBox{key: bytes.Repeat([]byte{0x42}, 32)}})

	newInsert := func(tick uint64, name string, encrypt bool) message.ImmutableMessage {
		mut := message.NewInsertMessageBuilderV1().
			WithVChannel("v1").
			WithHeader(&message.InsertMessageHeader{CollectionId: 100}).
			WithBody(&msgpb.InsertRequest{CollectionID: 100, CollectionName: name}).
			MustBuildMutable().
			WithTimeTick(tick).
			WithLastConfirmedUseMessageID()
		if encrypt {
			var err error
			mut, err = message.EncryptMutableMessageForWAL(mut, 7, 100)
			require.NoError(t, err)
		}
		return mut.IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tick)))
	}
	newTxn := func(bodyTick, commitTick uint64, name string, encrypt bool) message.ImmutableMessage {
		txnCtx := message.TxnContext{TxnID: message.TxnID(commitTick), Keepalive: message.TxnKeepaliveInfinite}
		begin := message.MustAsImmutableBeginTxnMessageV2(
			message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").
				WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).
				MustBuildMutable().WithTimeTick(bodyTick - 1).WithLastConfirmedUseMessageID().WithTxnContext(txnCtx).
				IntoImmutableMessage(walimplstest.NewTestMessageID(int64(bodyTick - 1))),
		)
		bodyMut := message.NewInsertMessageBuilderV1().
			WithVChannel("v1").
			WithHeader(&message.InsertMessageHeader{CollectionId: 100}).
			WithBody(&msgpb.InsertRequest{CollectionID: 100, CollectionName: name}).
			MustBuildMutable().
			WithTimeTick(bodyTick).
			WithLastConfirmedUseMessageID().
			WithTxnContext(txnCtx)
		if encrypt {
			var err error
			bodyMut, err = message.EncryptMutableMessageForWAL(bodyMut, 7, 100)
			require.NoError(t, err)
		}
		commit := message.MustAsImmutableCommitTxnMessageV2(
			message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").
				WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).
				MustBuildMutable().WithTimeTick(commitTick).WithLastConfirmedUseMessageID().WithTxnContext(txnCtx).
				IntoImmutableMessage(walimplstest.NewTestMessageID(int64(commitTick))),
		)
		txnMsg, err := message.NewImmutableTxnMessageBuilder(begin).
			Add(bodyMut.IntoImmutableMessage(walimplstest.NewTestMessageID(int64(bodyTick)))).
			Build(commit)
		require.NoError(t, err)
		return txnMsg
	}

	spillDir := t.TempDir()
	plainStandalone := newInsert(11, "cmek_plain_standalone_secret", false)
	plainTxn := newTxn(13, 14, "cmek_plain_txn_secret", false)
	encStandalone := newInsert(15, "cmek_enc_standalone_marker", true)
	encTxn := newTxn(17, 18, "cmek_enc_txn_marker", true)

	b := NewBuffer(10, WithCheckpointID(walimplstest.NewTestMessageID(10)), WithL1MaxBytes(0), WithL2Config(spillDir, 1<<20, 4<<20))
	defer b.Close()
	c, _, err := b.Pin(false)
	require.NoError(t, err)
	defer c.Close()

	// Advance checkpoint through 14 so plaintext batches protected via protectLocked
	// remain readable from held memory without ever touching seg_*.wal.
	b.TruncateWithID(14, plainTxn.MessageID())
	flushBatch(b, plainStandalone)
	flushBatch(b, plainTxn)

	entries, err := os.ReadDir(spillDir)
	require.NoError(t, err)
	require.Empty(t, entries, "plaintext standalone and txn records must never spill to disk under CMEK")

	// Encrypted standalone and txn records spill normally to seg_*.wal.
	flushBatch(b, encStandalone)
	flushBatch(b, encTxn)

	files, err := filepath.Glob(filepath.Join(spillDir, "seg_*.wal"))
	require.NoError(t, err)
	require.NotEmpty(t, files, "encrypted _ch batches must still spill to disk")
	for _, f := range files {
		raw, readErr := os.ReadFile(f)
		require.NoError(t, readErr)
		require.NotContains(t, string(raw), "cmek_plain_standalone_secret")
		require.NotContains(t, string(raw), "cmek_plain_txn_secret")
		require.NotContains(t, string(raw), "cmek_enc_standalone_marker")
		require.NotContains(t, string(raw), "cmek_enc_txn_marker")
	}

	// Cursor still reads all four records seamlessly across held memory and L2 disk.
	got, err := c.WindowAfter(t.Context(), 10, 18, "v1")
	require.NoError(t, err)
	require.Len(t, got, 4)
	require.Equal(t, uint64(11), got[0].TimeTick())
	require.Equal(t, uint64(14), got[1].TimeTick())
	require.Equal(t, uint64(15), got[2].TimeTick())
	require.Equal(t, uint64(18), got[3].TimeTick())
}

func BenchmarkReplicaFilteredL2(b *testing.B) {
	buf := NewBuffer(0, WithL1MaxBytes(0), WithL2Config(b.TempDir(), 64<<20, 128<<20))
	defer buf.Close()
	var tick uint64
	for range 100 {
		batch := make([]message.ImmutableMessage, 0, 1001)
		for range 1000 {
			tick++
			batch = append(batch, typedRecord(tick, "v1", message.MessageTypeInsert))
		}
		tick++
		flushBatch(buf, append(batch, typedRecord(tick, "", message.MessageTypeTimeTick))...)
	}
	flushBatch(buf, typedRecord(tick+1, "v1", message.MessageTypeCreatePartition), typedRecord(tick+2, "v1", message.MessageTypeCreateSegment))
	c, _, err := buf.Pin(false)
	require.NoError(b, err)
	defer c.Close()
	for _, tc := range []struct {
		name    string
		classes MessageClass
		count   int
	}{
		{"LegacyWindow", 0, int(tick) + 2},
		{"Schema", MessageClassVChannelDDL, 1},
		{"MetadataPrefix", MessageClassVChannelDDL | MessageClassCreateSegment, 2},
		{"GrowingDeletePrefix", MessageClassVChannelDDL | MessageClassCreateSegment | MessageClassDelete, 2},
	} {
		b.Run(tc.name, func(b *testing.B) {
			filter := WindowFilter{VChannel: "v1", ExactVChannel: tc.classes != 0, Classes: tc.classes}
			b.ReportAllocs()
			for b.Loop() {
				got, err := c.WindowAfterWithFilter(b.Context(), 0, tick+2, filter)
				if err != nil || len(got) != tc.count {
					b.Fatalf("window returned %d records, error %v", len(got), err)
				}
			}
		})
	}
}
