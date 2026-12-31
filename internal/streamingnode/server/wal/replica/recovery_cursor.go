package replica

import (
	"context"
	"io"
	"slices"
	"sort"
	"time"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// RecoveryCursor joins writer recovery to the existing replica scanner.
// The published checkpoint can pass the cursor while metadata is loading;
// keep the outstanding tail pinned until the recovery reader takes it.
type RecoveryCursor struct {
	buffer         *Buffer
	pinned         []*diskSegment // protected files detached on promotion
	through        uint64
	barrier        message.ImmutableMessage
	txns           *utility.TxnBuffer
	tombstones     *utility.TxnTombstones
	writer         bool
	captureBarrier bool
}

// Window returns the pinned interval through a query dispatch frontier.
func (c *RecoveryCursor) Window(ctx context.Context, through uint64, vchannel string) ([]message.ImmutableMessage, error) {
	b := c.buffer
	b.mu.Lock()
	if _, ok := b.cursors[c]; !ok || through < c.through || through > b.through {
		b.mu.Unlock()
		return nil, io.ErrUnexpectedEOF
	}
	return c.readLocked(ctx, c.through, through, false, WindowFilter{VChannel: vchannel})
}

// WindowAfter copies only (after, through] within the pinned interval without
// advancing the cursor.
func (c *RecoveryCursor) WindowAfter(ctx context.Context, after, through uint64, vchannel string) ([]message.ImmutableMessage, error) {
	return c.WindowAfterWithFilter(ctx, after, through, WindowFilter{VChannel: vchannel})
}

// WindowAfterWithFilter applies the requested channel and message classes to (after, through].
func (c *RecoveryCursor) WindowAfterWithFilter(ctx context.Context, after, through uint64, filter WindowFilter) ([]message.ImmutableMessage, error) {
	b := c.buffer
	b.mu.Lock()
	if _, ok := b.cursors[c]; !ok || after < c.through || through < after || through > b.through {
		b.mu.Unlock()
		return nil, io.ErrUnexpectedEOF
	}
	return c.readLocked(ctx, after, through, false, filter)
}

// TryWindowRangeL1 reads (after, through] strictly from in-memory L1 without
// performing any L2 disk or L3 WAL I/O. It returns ok=false when any portion
// of the requested range has already been spilled or evicted past l1From.
func (c *RecoveryCursor) TryWindowRangeL1(after, through uint64, vchannel string) ([]message.ImmutableMessage, bool, error) {
	return c.TryWindowRangeL1WithFilter(after, through, WindowFilter{VChannel: vchannel})
}

// TryWindowRangeL1WithFilter applies the requested channel and message classes to (after, through].
func (c *RecoveryCursor) TryWindowRangeL1WithFilter(after, through uint64, filter WindowFilter) ([]message.ImmutableMessage, bool, error) {
	b := c.buffer
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.cursors[c]; !ok || after < c.through || through < after || through > b.through {
		return nil, false, io.ErrUnexpectedEOF
	}
	if after < min(through, b.l1From) {
		return nil, false, nil
	}
	return b.windowL1Locked(after, through, filter), true, nil
}

func (b *Buffer) windowL1Locked(after, through uint64, filter WindowFilter) []message.ImmutableMessage {
	start := sort.Search(len(b.tail), func(i int) bool { return b.tail[i].TimeTick() > after })
	end := sort.Search(len(b.tail), func(i int) bool { return b.tail[i].TimeTick() > through })
	if filter.VChannel == "" && filter.Classes == 0 {
		return slices.Clone(b.tail[start:end])
	}
	return filterMessagesWithClasses(b.tail[start:end], b.tailClassRangeLocked(start, end), after, through, filter)
}

// readLocked takes an immutable snapshot of the index and L1 references.
// File reads and durable replay run without Buffer.mu. Only a successful
// transfer advances the writer. A query can read its window repeatedly.
func (c *RecoveryCursor) readLocked(ctx context.Context, after, through uint64, advance bool, filter WindowFilter) ([]message.ImmutableMessage, error) {
	b := c.buffer
	if err := ctx.Err(); err != nil {
		b.mu.Unlock()
		return nil, err
	}
	coldEnd := min(through, b.l1From)
	hot := b.windowL1Locked(after, through, filter)
	if after >= coldEnd {
		if advance {
			c.through = through
			b.truncateLocked()
		}
		b.pruneAndUnlock()
		return hot, nil
	}
	reads := snapshotSegments(nil, c.pinned, after, coldEnd, filter)
	reads = snapshotSegments(reads, b.disk.segments, after, coldEnd, filter)
	for _, batch := range b.disk.flushing {
		if batch.through() > after && batch.after < coldEnd {
			var confirmed message.MessageID
			if batch.through() <= coldEnd {
				confirmed = endConfirmedID(batch.messages)
			}
			reads = append(reads, diskRead{
				blockIndex:  blockIndex{after: max(batch.after, after), through: min(batch.through(), coldEnd), endConfirmed: confirmed},
				held:        batch.messages,
				heldClasses: batch.classes,
				filter:      filter,
			})
		}
	}
	b.mu.Unlock()
	defer func() {
		for _, r := range reads {
			if r.seg != nil {
				r.seg.release()
			}
		}
	}()
	result, err := b.readCold(ctx, reads, after, coldEnd, filter)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	if _, ok := b.cursors[c]; !ok || (advance && c.through != after) {
		b.mu.Unlock()
		return nil, io.ErrUnexpectedEOF
	}
	if advance {
		c.through = through
		n := 0
		for n < len(c.pinned) && c.pinned[n].through <= through {
			n++
		}
		defer releasePins(c.pinned[:n])
		c.pinned = c.pinned[n:]
		b.truncateLocked()
	}
	b.pruneAndUnlock()
	return append(result, hot...), nil
}

// readCold validates local blocks before issuing the only durable scan.
// This lets a corrupt suffix and an earlier cache miss share one replay.
func (b *Buffer) readCold(ctx context.Context, reads []diskRead, after, end uint64, filter WindowFilter) ([]message.ImmutableMessage, error) {
	// A pinned batch can be recorded while an older write is still pending.
	sort.Slice(reads, func(i, j int) bool { return reads[i].after < reads[j].after })
	pos, gaps := after, 0
	for _, r := range reads {
		if pos < r.after {
			gaps++
		}
		pos = r.through
	}
	if pos < end {
		gaps++
	}
	pos = after
	var anchor message.MessageID
	var prefix, suffix []message.ImmutableMessage
	var gapEnd uint64
	for _, r := range reads {
		if pos < r.after && gapEnd == 0 {
			if gaps > 1 {
				gapEnd = end
				break
			}
			gapEnd = r.after
		}
		msgs, err := r.read(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			mlog.Warn(ctx, "replica spill read failed, retrying from durable WAL", mlog.Err(err))
			gapEnd = end
			suffix = nil
			break
		}
		if gapEnd == 0 {
			prefix = append(prefix, msgs...)
			pos = r.through
			if r.endConfirmed != nil {
				anchor = r.endConfirmed
			}
		} else {
			suffix = append(suffix, msgs...)
		}
	}
	if pos == end {
		return prefix, nil
	}
	if gapEnd == 0 {
		gapEnd = end
	}
	replay, err := b.replay(ctx, pos, gapEnd, anchor, filter)
	if err != nil {
		return nil, err
	}
	return append(append(prefix, replay...), suffix...), nil
}

func (b *Buffer) replay(ctx context.Context, after, through uint64, anchor message.MessageID, filter WindowFilter) ([]message.ImmutableMessage, error) {
	b.mu.Lock()
	checkpoint, id := b.checkpoint, b.checkpointID
	b.mu.Unlock()
	if after < checkpoint || id == nil || b.reader == nil {
		return nil, merr.WrapErrServiceUnavailable("replica cache gap has no safe WAL checkpoint")
	}
	// Each message's LastConfirmedMessageID guarantees recovery of every record
	// with TimeTick > its own tick. When a prefix block ended at after >= checkpoint
	// with a newer LastConfirmedMessageID, start the physical scan there instead of
	// rescanning from the older global checkpointID.
	startID := id
	if anchor != nil && anchor.WALName() == id.WALName() && id.LT(anchor) {
		startID = anchor
	}
	// ReadRange verifies the physical scan starts at startID before accepting any
	// records, so a checkpoint advancing while ReadRange runs cannot hide a gap.
	msgs, err := b.reader.ReadRange(ctx, startID, after, through, filter.VChannel)
	if err != nil {
		return nil, err
	}
	return filterMessagesWithFilter(msgs, after, through, filter), nil
}

// Pin holds the buffered tail while a consumer reads its durable baseline.
// A writer also needs unfinished transactions when its recovery barrier arrives.
func (b *Buffer) Pin(writer bool) (*RecoveryCursor, uint64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, 0, io.EOF
	}
	c := &RecoveryCursor{buffer: b, through: b.floor, writer: writer, captureBarrier: writer}
	b.cursors[c] = struct{}{}
	return c, b.floor, nil
}

// ObserveRecoveryBarrier runs on the scanner goroutine, before it publishes
// the batch. Capture both unfinished transactions and retained Commit results at that cut.
func (b *Buffer) ObserveRecoveryBarrier(barrier message.ImmutableMessage, txns *utility.TxnBuffer, tombstones *utility.TxnTombstones) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for c := range b.cursors {
		if c.captureBarrier {
			c.txns = txns.Snapshot()
			c.tombstones = tombstones.Snapshot()
			c.barrier = barrier
		}
	}
}

func (c *RecoveryCursor) TakeTransactions(barrier message.ImmutableMessage) (*utility.TxnBuffer, *utility.TxnTombstones, bool) {
	b := c.buffer
	b.mu.Lock()
	defer b.mu.Unlock()
	if c.barrier == nil || c.barrier.TimeTick() != barrier.TimeTick() {
		return nil, nil, false
	}
	txns, tombstones := c.txns, c.tombstones
	c.barrier, c.txns, c.tombstones, c.captureBarrier = nil, nil, nil, false
	return txns, tombstones, true
}

// AdvanceToCheckpoint aligns the buffer's published checkpoint with an
// authoritative catalog snapshot and moves the cursor forward to at least
// tick so Promote does not replay history already covered by the snapshot.
func (c *RecoveryCursor) AdvanceToCheckpoint(tick uint64, id message.MessageID) {
	b := c.buffer
	b.mu.Lock()
	b.updateCheckpointLocked(tick, id)
	if _, ok := b.cursors[c]; ok && tick > c.through {
		c.through = tick
	}
	b.truncateLocked()
	b.pruneAndUnlock()
}

// TakeAvailable transfers the pinned suffix to the writer after it fenced catalog publication.
func (c *RecoveryCursor) TakeAvailable(ctx context.Context) ([]message.ImmutableMessage, error) {
	b := c.buffer
	b.mu.Lock()
	if _, ok := b.cursors[c]; !ok {
		b.mu.Unlock()
		return nil, io.EOF
	}
	if b.through <= c.through {
		b.mu.Unlock()
		return nil, ctx.Err()
	}
	return c.readLocked(ctx, c.through, b.through, true, WindowFilter{})
}

func (c *RecoveryCursor) Next(ctx context.Context) ([]message.ImmutableMessage, error) {
	b := c.buffer
	for {
		b.mu.Lock()
		if _, ok := b.cursors[c]; !ok {
			b.mu.Unlock()
			return nil, io.EOF
		}
		if b.through > c.through {
			return c.readLocked(ctx, c.through, b.through, true, WindowFilter{})
		}
		changed := b.changed
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}

func (c *RecoveryCursor) Close() {
	b := c.buffer
	b.mu.Lock()
	defer releasePins(c.pinned)
	c.pinned = nil
	defer b.pruneAndUnlock()
	delete(b.cursors, c)
	c.barrier, c.txns, c.tombstones = nil, nil, nil
	b.truncateLocked()
	b.notifyLocked()
}

// Progress snapshots the scanner prefix and its next notification under one lock.
func (b *Buffer) Progress() (through uint64, changed <-chan struct{}, closed bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.through, b.changed, b.closed
}

// WaitThrough requires physical scanner coverage for query floors and writer handoff.
func (b *Buffer) WaitThrough(ctx context.Context, through uint64) error {
	return b.WaitThroughUntil(ctx, time.Time{}, through)
}

// WaitThroughUntil bounds the wait for scanner coverage. A zero deadline follows ctx.
func (b *Buffer) WaitThroughUntil(ctx context.Context, waitDeadline time.Time, through uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.closedAtomic.Load() {
		return io.EOF
	}
	if b.throughAtomic.Load() >= through {
		return nil
	}

	var timeout <-chan time.Time
	for {
		current, changed, closed := b.Progress()
		if closed {
			return io.EOF
		}
		if current >= through {
			return nil
		}
		if timeout == nil && !waitDeadline.IsZero() {
			remaining := time.Until(waitDeadline)
			if remaining <= 0 {
				return context.DeadlineExceeded
			}
			timer := time.NewTimer(remaining)
			defer timer.Stop()
			timeout = timer.C
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timeout:
			if err := ctx.Err(); err != nil {
				return err
			}
			return context.DeadlineExceeded
		case <-changed:
		}
	}
}

func (b *Buffer) notifyLocked() { close(b.changed); b.changed = make(chan struct{}) }

// ObserveSwitch records the physical route in scanner order, including links
// replayed from a LastConfirmed position before the logical checkpoint.
func (b *Buffer) ObserveSwitch(tick uint64, start message.MessageID) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if tick > b.switchTick {
		b.switchTick, b.switchStart = tick, start
		b.notifyLocked()
	}
}

func (b *Buffer) WriterPosition() (uint64, message.MessageID) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.switchTick, b.switchStart
}

// WaitWriterBarrier waits for this writer's own probe on the logical stream.
// A newer link wins even on A -> B -> A, where an obsolete probe may become
// physically readable again. The caller then fences and probes the linked leg.
func (c *RecoveryCursor) WaitWriterBarrier(ctx context.Context, tick uint64, probe message.ImmutableMessage) (uint64, message.MessageID, error) {
	b := c.buffer
	for {
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return 0, nil, io.EOF
		}
		if b.switchTick > tick {
			next, start := b.switchTick, b.switchStart
			b.mu.Unlock()
			return next, start, nil
		}
		observed, changed := c.barrier, b.changed
		b.mu.Unlock()
		if observed != nil && observed.TimeTick() == probe.TimeTick() {
			return tick, nil, nil
		}
		select {
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		case <-changed:
		}
	}
}
