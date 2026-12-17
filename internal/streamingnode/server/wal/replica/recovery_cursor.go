package replica

import (
	"context"
	"io"
	"slices"
	"sort"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// RecoveryCursor joins writer recovery to the existing replica scanner.
// The published checkpoint can pass the cursor while metadata is loading;
// keep the outstanding tail pinned until the recovery reader takes it.
type RecoveryCursor struct {
	buffer         *Buffer
	through        uint64
	barrier        message.ImmutableMessage
	txns           *utility.TxnBuffer
	tombstones     *utility.TxnTombstones
	captureBarrier bool
}

// Window returns the pinned interval through a query dispatch frontier.
func (c *RecoveryCursor) Window(through uint64) ([]message.ImmutableMessage, error) {
	b := c.buffer
	b.mu.Lock()
	defer b.mu.Unlock()
	return c.windowLocked(c.through, through)
}

// WindowAfter copies only (after, through] within the pinned interval without
// advancing the cursor.
func (c *RecoveryCursor) WindowAfter(after, through uint64) ([]message.ImmutableMessage, error) {
	b := c.buffer
	b.mu.Lock()
	defer b.mu.Unlock()
	return c.windowLocked(after, through)
}

func (c *RecoveryCursor) windowLocked(after, through uint64) ([]message.ImmutableMessage, error) {
	b := c.buffer
	if _, ok := b.cursors[c]; !ok || after < c.through || through < after || through > b.through {
		return nil, io.ErrUnexpectedEOF
	}
	start := sort.Search(len(b.tail), func(i int) bool { return b.tail[i].TimeTick() > after })
	end := sort.Search(len(b.tail), func(i int) bool { return b.tail[i].TimeTick() > through })
	return slices.Clone(b.tail[start:end]), nil
}

// Pin holds the buffered tail while a consumer reads its durable baseline.
// A writer also needs unfinished transactions when its recovery barrier arrives.
func (b *Buffer) Pin(writer bool) (*RecoveryCursor, uint64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, 0, io.EOF
	}
	c := &RecoveryCursor{buffer: b, through: b.floor, captureBarrier: writer}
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

// TakeAvailable transfers the pinned suffix to the writer after it fenced catalog publication.
func (c *RecoveryCursor) TakeAvailable() ([]message.ImmutableMessage, error) {
	b := c.buffer
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.cursors[c]; !ok {
		return nil, io.EOF
	}
	return c.takeAvailableLocked(), nil
}

func (c *RecoveryCursor) takeAvailableLocked() []message.ImmutableMessage {
	tail := c.buffer.tail
	i := sort.Search(len(tail), func(i int) bool { return tail[i].TimeTick() > c.through })
	batch := slices.Clone(tail[i:])
	c.through = c.buffer.through
	c.buffer.truncateLocked()
	return batch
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
			batch := c.takeAvailableLocked()
			b.mu.Unlock()
			return batch, nil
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
	defer b.mu.Unlock()
	delete(b.cursors, c)
	c.barrier, c.txns, c.tombstones = nil, nil, nil
	b.truncateLocked()
	b.notifyLocked()
}

// WaitThrough requires physical scanner coverage for writer handoff.
func (b *Buffer) WaitThrough(ctx context.Context, through uint64) error {
	return b.waitThrough(ctx, through, false)
}

// WaitQueryThrough also accepts an empty suffix beyond the scanned prefix.
func (b *Buffer) WaitQueryThrough(ctx context.Context, through uint64) error {
	return b.waitThrough(ctx, through, true)
}

func (b *Buffer) waitThrough(ctx context.Context, through uint64, query bool) error {
	for {
		b.mu.Lock()
		prefix := b.through
		if query {
			prefix = b.effectiveThroughLocked()
		}
		closed, ready, changed := b.closed, prefix >= through, b.changed
		b.mu.Unlock()
		if closed {
			return io.EOF
		}
		if ready {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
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
