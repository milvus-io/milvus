package idempotency

import (
	"container/list"
	"context"
	"sync"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/idempotency/spill"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

type IdempotencyKey string

type BeginDecision int

const (
	BeginDecisionOwner BeginDecision = iota
	BeginDecisionWait
	BeginDecisionDuplicate
)

type WindowConfig struct {
	TTL          time.Duration
	MaxSize      int
	MinCount     int
	MaxCount     int
	ttlNow       func() time.Duration
	MaxKeyLength int
	Now          func() time.Time
}

// Window owns one VChannel's key scope and pending requests. Committed
// records share the PChannel manager's mutex, budget and LRU lifecycle.
type Window struct {
	mu         *sync.Mutex
	manager    *windowManager
	vchannel   string
	entries    map[IdempotencyKey]*cachedRecord
	inflight   map[IdempotencyKey]*PendingEntry
	order      list.List
	users      int // active interceptor calls holding this window
	hadRecords bool
	dropped    bool
	heapIndex  int
	bytes      int
}

type PendingEntry struct {
	Key       IdempotencyKey
	State     EntryState
	StartedAt time.Time
	// done is closed exactly once by the owner (Complete/Fail). It carries no
	// value: the result is published into result before done is closed, so any
	// number of waiters can read it after observing the close. A buffered
	// single-value channel would only deliver to the first reader and hand the
	// rest the zero value, breaking concurrent duplicate requests.
	done   chan struct{}
	result PendingResult
}

type EntryState int

const (
	EntryStateAdding EntryState = iota
)

type BeginResult struct {
	Decision BeginDecision
	Pending  *PendingEntry
	Entry    *idempotencyview.Record
	Err      error
}

type CommitResult struct {
	CommitTimeTick         uint64
	MessageID              *commonpb.MessageID
	LastConfirmedMessageID *commonpb.MessageID
	IdempotentResult       *messagespb.IdempotentInsertResult
}

type PendingResult struct {
	Entry *idempotencyview.Record
	Err   error
	// OwnerResolved reports that this result was published by the owner
	// (Complete or Fail), which necessarily happens after the owner's Build
	// consumed its txn insert-result buffer — so a same-txnID waiter may safely
	// reclaim the (vchannel, txnID) buffer. It stays false when Wait exited on
	// the waiter's own context: the owner may not have reached Build yet, and
	// removing the buffer then would destroy the owner's un-built results.
	OwnerResolved bool
}

func NewWindow(config WindowConfig) *Window {
	return newWindowManager(config).newWindow("")
}

func NewWindowFromSnapshot(config WindowConfig, snapshot *idempotencyview.Snapshot) *Window {
	if snapshot == nil {
		return NewWindow(config)
	}
	manager := newWindowManager(config)
	return manager.restore(map[string]*idempotencyview.Snapshot{snapshot.VChannel: snapshot})[snapshot.VChannel]
}

func (w *Window) Begin(key IdempotencyKey, msg message.MutableMessage) BeginResult {
	result, duplicate := w.begin(key, msg)
	if duplicate != nil {
		result.Entry, result.Err = duplicate.Expand()
		if result.Err != nil {
			w.mu.Lock()
			w.manager.storageFailure(result.Err)
			w.mu.Unlock()
		}
	}
	return result
}

// Return an immutable duplicate so Begin can expand it outside the shared PChannel lock.
func (w *Window) begin(key IdempotencyKey, msg message.MutableMessage) (BeginResult, *spill.Record) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.vchannel == "" {
		w.vchannel = vchannelOf(msg)
	}
	now := w.manager.config.Now()
	w.manager.expireLocked(now, 256)
	if entry, ok := w.entries[key]; ok {
		if !w.manager.expired(entry.SourceTimeTick, now) {
			w.manager.touchLocked(entry)
			observeWindowDuplicate(vchannelOf(msg))
			return BeginResult{Decision: BeginDecisionDuplicate}, &entry.Record
		}
		w.manager.removeLocked(entry)
	}

	if pending, ok := w.inflight[key]; ok {
		return BeginResult{Decision: BeginDecisionWait, Pending: pending}, nil
	}
	// A shared DB failure can precede the background notification to this WAL.
	if w.manager.spill != nil {
		w.manager.storageFailure(w.manager.spill.Err())
	}
	if w.manager.storageErr != nil {
		return BeginResult{Err: w.manager.storageErr}, nil
	}
	if w.manager.spill != nil && w.manager.spill.MayContain(w.vchannel) {
		if w.manager.metrics != nil {
			w.manager.metrics.probes.Inc()
		}
		entry, err := w.manager.spill.Get(w.vchannel, string(key), idempotencyview.Cutoff(now, w.manager.ttl()))
		if err != nil {
			w.manager.storageFailure(err)
			return BeginResult{Err: w.manager.storageErr}, nil
		}
		if entry != nil {
			if w.manager.metrics != nil {
				w.manager.metrics.hits.Inc()
			}
			// Drop may already have retired a cold-only channel's counters.
			if w.hadRecords {
				observeWindowDuplicate(w.vchannel)
			}
			return BeginResult{Decision: BeginDecisionDuplicate}, entry
		}
	}

	pending := &PendingEntry{
		Key:       key,
		State:     EntryStateAdding,
		StartedAt: now,
		done:      make(chan struct{}),
	}
	w.inflight[key] = pending
	observeWindowInflight(vchannelOf(msg), len(w.inflight))
	return BeginResult{Decision: BeginDecisionOwner, Pending: pending}, nil
}

func (w *Window) Complete(pending *PendingEntry, result CommitResult, msg message.MutableMessage) (bool, int) {
	w.mu.Lock()
	defer w.mu.Unlock()

	current, ok := w.inflight[pending.Key]
	if !ok || current != pending {
		return false, 0
	}

	delete(w.inflight, pending.Key)
	entry, evicted := w.storeLocked(pending.Key, result)
	observeWindowEntries(vchannelOf(msg), len(w.entries))
	observeWindowInflight(vchannelOf(msg), len(w.inflight))

	pending.result = PendingResult{Entry: entry, OwnerResolved: true}
	close(pending.done)
	return true, evicted
}

// Record remembers a write that this window never arbitrated: a replicated
// write, which the replicate interceptor appends unconditionally. There is no
// inflight phase and no waiter to resolve. An entry already held for the key is
// replaced: the source cluster evicted the key and a client legally reused it,
// so the newer write is the one a retry must see. Returns the number of
// entries evicted by the byte cap.
func (w *Window) Record(key IdempotencyKey, result CommitResult, msg message.MutableMessage) int {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.forgetColdLocked(key)
	_, evicted := w.storeLocked(key, result)
	observeWindowEntries(vchannelOf(msg), len(w.entries))
	return evicted
}

// Forget drops the entry held for key, if any. It is used when a write for key
// landed but its result cannot be recorded: an entry still held for the key
// would then describe an older write, and would answer a retry with that
// write's primary keys. Without the entry the retry appends again. inflight is
// untouched: a replicated write never owns an inflight slot.
func (w *Window) Forget(key IdempotencyKey) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if old := w.entries[key]; old != nil {
		w.manager.removeLocked(old)
	}
	if w.manager.spill != nil {
		w.manager.storageFailure(w.manager.spill.Forget(w.vchannel, string(key)))
	}
}

func (w *Window) forgetColdLocked(key IdempotencyKey) {
	if w.manager.spill != nil && w.entries[key] == nil {
		w.manager.storageFailure(w.manager.spill.Forget(w.vchannel, string(key)))
	}
}

func (w *Window) storeLocked(key IdempotencyKey, result CommitResult) (*idempotencyview.Record, int) {
	entry := &idempotencyview.Record{
		SourceMessageID:        result.MessageID,
		SourceTimeTick:         result.CommitTimeTick,
		LastConfirmedMessageID: result.LastConfirmedMessageID,
		IdempotencyKey:         string(key),
		InsertResult:           result.IdempotentResult,
	}
	now := w.manager.config.Now()
	return entry, w.manager.admitLocked(w, entry, now)
}

func (w *Window) Fail(pending *PendingEntry, err error, msg message.MutableMessage) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	current, ok := w.inflight[pending.Key]
	if !ok || current != pending {
		return false
	}
	delete(w.inflight, pending.Key)
	observeWindowInflight(vchannelOf(msg), len(w.inflight))
	pending.result = PendingResult{Err: err, OwnerResolved: true}
	close(pending.done)
	return true
}

func (p *PendingEntry) Wait(ctx context.Context, msg message.MutableMessage) PendingResult {
	// The owner may be suspended in resource preparation. Waiting here with
	// the role lock held would still block topology changes on its behalf.
	var result PendingResult
	result.Err = interceptors.WaitOutsideAppend(ctx, func() error {
		select {
		case <-p.done:
			result = p.result
			return result.Err
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if result.Err == nil {
		observeWindowDuplicate(vchannelOf(msg))
	}
	return result
}

func (w *Window) Len() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.entries)
}

func (w *Window) InflightLen() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.inflight)
}
