// Package replica manages the shared WAL observations of a node-bound replica.
package replica

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// RangeReader replays assembled messages in (after, through] from an
// inclusive physical checkpoint, following any intervening WAL switches.
type RangeReader interface {
	ReadRange(ctx context.Context, startID message.MessageID, after, through uint64, vchannel string) ([]message.ImmutableMessage, error)
}

type BufferOption func(*Buffer)

func WithCheckpointID(id message.MessageID) BufferOption {
	return func(b *Buffer) { b.checkpointID = id }
}

func WithRangeReader(reader RangeReader) BufferOption {
	return func(b *Buffer) { b.reader = reader }
}

func WithCacheEnabled(enabled bool) BufferOption {
	return func(b *Buffer) { b.cacheEnabled = enabled }
}

func WithL1MaxBytes(n int64) BufferOption {
	return func(b *Buffer) { b.maxBytes = max(0, n) }
}

func WithL2Config(dir string, segmentBytes, maxBytes int64) BufferOption {
	return WithDiskBudget(dir, segmentBytes, NewDiskBudget(maxBytes))
}

func WithDiskBudget(dir string, segmentBytes int64, budget *DiskBudget) BufferOption {
	return func(b *Buffer) {
		if budget.capacity > 0 && segmentBytes > 0 && dir != "" {
			b.disk.dir, b.disk.target, b.disk.budget = dir, segmentBytes, budget
		}
	}
}

// Buffer holds the scanner's confirmed stream. The logical floor protects
// metadata cleanup independently of cache eviction and physical WAL retention.
type Buffer struct {
	queryMVCC   *mvcc.QueryMVCCManager
	switchTick  uint64
	switchStart message.MessageID
	// Serialize scanner delivery with draining the worker on role changes.
	writerMu                   sync.Mutex
	mu                         sync.Mutex
	floor, through, checkpoint uint64
	checkpointID               message.MessageID
	reader                     RangeReader
	cacheEnabled               bool
	disk                       diskSpillStore
	l1From                     uint64
	maxBytes, memoryBytes      int64
	queryThrough               uint64 // Same-term coverage survives replacement of the empty suffix.
	emptyTerm                  int64
	emptyAfter, emptyThrough   uint64
	tail                       []message.ImmutableMessage
	closed                     bool
	changed                    chan struct{}
	floorChanged               chan struct{}
	cursors                    map[*RecoveryCursor]struct{}
}

func NewBuffer(recoveredThrough uint64, opts ...BufferOption) *Buffer {
	b := &Buffer{
		queryMVCC:    mvcc.NewReplicaQueryMVCCManager(recoveredThrough),
		floor:        recoveredThrough,
		through:      recoveredThrough,
		queryThrough: recoveredThrough,
		checkpoint:   recoveredThrough,
		l1From:       recoveredThrough,
		maxBytes:     math.MaxInt64,
		cacheEnabled: true,
		changed:      make(chan struct{}),
		cursors:      make(map[*RecoveryCursor]struct{}),
	}
	for _, opt := range opts {
		opt(b)
	}
	if b.disk.dir != "" {
		// Only remove this replica's old cache files, never the storage root.
		files, _ := os.ReadDir(b.disk.dir)
		for _, f := range files {
			if match, _ := filepath.Match("seg_*.wal", f.Name()); match && !f.IsDir() {
				_ = os.Remove(filepath.Join(b.disk.dir, f.Name()))
			}
		}
	}
	if b.cacheEnabled {
		b.startSpill()
	}
	return b
}

func (b *Buffer) QueryMVCC() *mvcc.QueryMVCCManager { return b.queryMVCC }

func (b *Buffer) Through() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.through
}

// ObserveEmptyRange records a writer's proof that (after, through] is empty.
// Even a snapshot without a proof fences coverage from an older writer.
func (b *Buffer) ObserveEmptyRange(term int64, after, through uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || term < b.emptyTerm {
		return
	}
	if term > b.emptyTerm {
		b.emptyTerm = term
		b.emptyAfter, b.emptyThrough = 0, 0
		b.queryThrough = b.through
	}
	if through == 0 || through < b.emptyThrough || (through == b.emptyThrough && after <= b.emptyAfter) {
		return
	}
	b.emptyAfter, b.emptyThrough = after, through
	if through := b.effectiveThroughLocked(); through > b.queryThrough {
		b.queryThrough = through
		b.notifyLocked()
	}
}

func (b *Buffer) effectiveThroughLocked() uint64 {
	if b.emptyThrough > b.through && b.through >= b.emptyAfter {
		return b.emptyThrough
	}
	return b.through
}

// QueryThrough includes a proven empty suffix only for query planning.
func (b *Buffer) QueryThrough() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.queryThrough
}

// Observe accepts one ordered, confirmed batch from the scanner.
func (b *Buffer) Observe(batch []message.ImmutableMessage, through uint64) {
	b.writerMu.Lock()
	defer b.writerMu.Unlock()
	b.mu.Lock()
	if b.closed || through <= b.through {
		b.mu.Unlock()
		return
	}
	for len(batch) > 0 && batch[0].TimeTick() <= b.through {
		batch = batch[1:]
	}
	for _, msg := range batch {
		if tick := msg.TimeTick(); tick > b.through {
			// A record can contradict either the latest suffix or an earlier
			// proof retained while waiting to reach the next lower bound.
			if (b.queryThrough > b.through && (msg.MessageType() == message.MessageTypeRecoveryBarrier || tick <= b.queryThrough)) ||
				(tick > b.emptyAfter && tick <= b.emptyThrough) {
				b.emptyAfter, b.emptyThrough = 0, 0
				b.queryThrough = b.through
			}
			b.tail = append(b.tail, msg)
			b.memoryBytes += messageBytes(msg)
		}
	}
	b.queryMVCC.ObserveReplica(batch, through)
	b.through = through
	b.queryThrough = max(b.queryThrough, b.effectiveThroughLocked())
	b.notifyLocked()
	b.truncateLocked()
	b.mu.Unlock()
}

// spillLocked hands off at most two batches, including the one being
// encoded. A slow disk cannot backpressure the scanner.
func (b *Buffer) spillLocked(limit uint64) {
	d := &b.disk
	var size int64
	n := 0
	for _, m := range b.tail {
		if m.TimeTick() > limit {
			break
		}
		next := messageBytes(m)
		if n > 0 && size+next > blockSize {
			break
		}
		size += next
		n++
		// Keep the hot suffix for caches smaller than one block.
		if b.maxBytes < blockSize && b.memoryBytes-size <= b.maxBytes {
			break
		}
	}
	// TimeTick windows cannot split records sharing a timestamp (for
	// example a data message and its persisted confirmation).
	for n < len(b.tail) && b.tail[n].TimeTick() == b.tail[n-1].TimeTick() {
		size += messageBytes(b.tail[n])
		n++
	}
	batch := spillBatch{after: b.l1From, messages: b.tail[:n], size: size}
	if d.queue != nil && len(d.flushing) < cap(d.queue) {
		batch.messages = slices.Clone(batch.messages)
		d.flushing = append(d.flushing, batch)
		d.pending.Add(1)
		d.queue <- batch
	} else {
		b.protectLocked(batch)
	}
	b.releaseLocked(batch.through())
}

func messageBytes(m message.ImmutableMessage) int64 {
	size := m.EstimateSize()
	if txn, ok := m.(message.ImmutableTxnMessage); ok {
		size += txn.Begin().EstimateSize() + txn.Commit().EstimateSize()
	}
	return int64(size)
}

func (b *Buffer) SetCacheEnabled(enabled bool) {
	b.writerMu.Lock()
	defer b.writerMu.Unlock()
	b.mu.Lock()
	if b.cacheEnabled == enabled || b.closed {
		b.mu.Unlock()
		return
	}
	if enabled {
		b.startSpill()
	} else {
		b.stopSpillLocked()
		// An RO loader may still need records no longer covered by the WAL.
		// Transfer only those file references to that cursor before unlinking
		// the cache. No new RW reader can acquire these retired segments.
		for c := range b.cursors {
			for _, seg := range b.disk.segments {
				if seg.file != nil && c.through < seg.through && seg.after() < b.checkpoint {
					seg.refs.Add(1)
					c.pinned = append(c.pinned, seg)
				}
			}
		}
	}
	b.cacheEnabled = enabled
	b.truncateLocked()
	if enabled {
		// Demotion normally has no consumers left. Preserve only outstanding
		// deliveries if a cursor is still finishing its last batch.
		b.releaseLocked(b.consumedLocked())
	}
	b.pruneAndUnlock()
}

func (b *Buffer) Truncate(published uint64) {
	b.TruncateWithID(published, nil)
}

// TruncateWithID updates the published pair even if it leads the scanner.
// An older physical ID must never be paired with a newer logical position.
func (b *Buffer) TruncateWithID(published uint64, id message.MessageID) {
	b.mu.Lock()
	b.updateCheckpointLocked(published, id)
	b.truncateLocked()
	b.pruneAndUnlock()
}

func (b *Buffer) updateCheckpointLocked(published uint64, id message.MessageID) {
	if published > b.checkpoint ||
		published == b.checkpoint && id != nil && (b.checkpointID == nil || b.checkpointID.WALName() == id.WALName() && b.checkpointID.LT(id)) {
		b.checkpoint, b.checkpointID = published, id
	}
}

func (b *Buffer) consumedLocked() uint64 {
	consumed := b.through
	for c := range b.cursors {
		consumed = min(consumed, c.through)
	}
	return consumed
}

func (b *Buffer) writerConsumedLocked() uint64 {
	consumed := b.through
	for c := range b.cursors {
		if c.writer {
			consumed = min(consumed, c.through)
		}
	}
	return consumed
}

func (b *Buffer) truncateLocked() {
	consumed := b.consumedLocked()
	floor := min(consumed, b.checkpoint)
	if floor > b.floor {
		b.floor = floor
		if b.floorChanged != nil {
			close(b.floorChanged)
			b.floorChanged = nil
		}
	}
	if b.cacheEnabled {
		b.releaseLocked(floor)
	} else {
		b.releaseLocked(consumed)
	}
	if b.closed {
		return
	}
	// Enforce the L1 memory bound both in RO cache mode and in RW mode when a
	// lagging query cursor pins b.tail past records already drained by writers.
	limit := b.through
	if !b.cacheEnabled {
		limit = b.writerConsumedLocked()
	}
	for len(b.tail) > 0 && b.memoryBytes > b.maxBytes && b.tail[0].TimeTick() <= limit {
		b.spillLocked(limit)
	}
}

func (b *Buffer) releaseLocked(through uint64) {
	b.l1From = max(b.l1From, through)
	for len(b.tail) > 0 && b.tail[0].TimeTick() <= through {
		b.memoryBytes -= messageBytes(b.tail[0])
		b.tail[0] = nil
		b.tail = b.tail[1:]
	}
	if len(b.tail) == 0 {
		b.tail = nil
	}
}

func (b *Buffer) pruneAndUnlock() {
	retired := b.disk.pruneLocked(b.floor, !b.cacheEnabled, b.closed)
	// A file straddling the checkpoint can outlive its last pin. Recheck
	// the node quota even if this replica never receives another write.
	recheck := b.disk.evictionDeferred && b.floor >= b.checkpoint
	if recheck {
		b.disk.evictionDeferred = false
	}
	b.mu.Unlock()
	for _, seg := range retired {
		seg.remove()
	}
	if recheck {
		b.disk.budget.evict()
	}
}

// Floor returns the prefix that no recovery cursor can replay. A watcher can
// take the notification and its value under the same lock.
func (b *Buffer) Floor() (uint64, <-chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.floorChanged == nil {
		b.floorChanged = make(chan struct{})
	}
	return b.floor, b.floorChanged
}

func (b *Buffer) Close() {
	b.writerMu.Lock()
	defer b.writerMu.Unlock()
	b.mu.Lock()
	b.closed = true
	b.stopSpillLocked()
	var pinned []*diskSegment
	for c := range b.cursors {
		pinned = append(pinned, c.pinned...)
		c.pinned = nil
		c.barrier, c.txns, c.tombstones = nil, nil, nil
	}
	clear(b.cursors)
	b.notifyLocked()
	for _, m := range b.tail {
		b.memoryBytes -= messageBytes(m)
	}
	b.tail = nil
	b.pruneAndUnlock()
	releasePins(pinned)
	if b.disk.dir != "" {
		_ = os.Remove(b.disk.dir)
		_ = os.Remove(filepath.Dir(b.disk.dir))
	}
}
