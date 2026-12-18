// Package replica manages the shared WAL observations of a node-bound replica.
package replica

import (
	"sync"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// Buffer holds transaction-assembled messages above the last published checkpoint.
// Only the scanner that owns this instance may publish batches. A batch ends at
// a confirmation and contains all effects through that confirmation.
type Buffer struct {
	queryMVCC *mvcc.QueryMVCCManager
	// The last durable cross-backend link survives suffix truncation. A future
	// writer needs its native anchor even if the query buffer is already empty.
	switchTick                 uint64
	switchStart                message.MessageID
	mu                         sync.Mutex
	floor, through, checkpoint uint64
	queryThrough               uint64 // Previously proven coverage survives replacement of the empty suffix.
	emptyAfter, emptyThrough   uint64
	tail                       []message.ImmutableMessage
	closed                     bool
	changed                    chan struct{}
	floorChanged               chan struct{}
	cursors                    map[*RecoveryCursor]struct{}
}

func NewBuffer(recoveredThrough uint64) *Buffer {
	return &Buffer{
		queryMVCC:    mvcc.NewReplicaQueryMVCCManager(recoveredThrough),
		floor:        recoveredThrough,
		through:      recoveredThrough,
		queryThrough: recoveredThrough,
		checkpoint:   recoveredThrough,
		changed:      make(chan struct{}),
		cursors:      make(map[*RecoveryCursor]struct{}),
	}
}

func (b *Buffer) QueryMVCC() *mvcc.QueryMVCCManager { return b.queryMVCC }

func (b *Buffer) Through() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.through
}

// ObserveEmptyRange records a writer's proof that (after, through] is empty.
// The scanner must still deliver every effect up to and including after.
func (b *Buffer) ObserveEmptyRange(after, through uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || through == 0 || through < b.emptyThrough || (through == b.emptyThrough && after <= b.emptyAfter) {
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

// Observe accepts an ordered batch from the scanner. The caller transfers the
// slice and may release its own references to the immutable messages.
func (b *Buffer) Observe(batch []message.ImmutableMessage, through uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || through <= b.through {
		return
	}
	// A physical restart anchor can precede the logical checkpoint.
	for len(batch) > 0 && batch[0].TimeTick() <= b.through {
		batch = batch[1:]
	}
	b.queryMVCC.ObserveReplica(batch, through)
	b.through = through
	b.queryThrough = max(b.queryThrough, b.effectiveThroughLocked())
	b.notifyLocked()
	b.tail = append(b.tail, batch...)
	b.truncateLocked()
}

func (b *Buffer) Truncate(published uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.checkpoint = max(b.checkpoint, published)
	b.truncateLocked()
}

func (b *Buffer) truncateLocked() {
	floor := min(b.through, b.checkpoint)
	for c := range b.cursors {
		floor = min(floor, c.through)
	}
	if floor <= b.floor {
		return
	}
	b.floor = floor
	if b.floorChanged != nil {
		close(b.floorChanged)
		b.floorChanged = nil
	}
	n := 0
	for n < len(b.tail) && b.tail[n].TimeTick() <= floor {
		n++
	}
	clear(b.tail[:n])
	b.tail = b.tail[n:]
	if len(b.tail) == 0 {
		b.tail = nil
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
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	for c := range b.cursors {
		c.barrier, c.txns, c.tombstones = nil, nil, nil
	}
	clear(b.cursors)
	b.notifyLocked()
	b.tail = nil
}
