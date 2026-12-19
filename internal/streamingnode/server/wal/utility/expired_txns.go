package utility

import (
	"container/list"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// ExpiredTxns retains only definite pre-commit outcomes, in retirement order.
// Its owner serializes access (the recovery scanner or the live transaction manager).
// It owns no sessions, callbacks or LCMID pins. Insertion follows the WAL's
// monotonic TimeTick, so a FIFO suffices for both age and capacity eviction.
type ExpiredTxns struct {
	entries  map[message.TxnID]*list.Element
	order    list.List
	timeTick uint64
}

type expiredTxn struct {
	id       message.TxnID
	timeTick uint64
}

// NewExpiredTxns creates an empty failure history. The zero value is also usable.
func NewExpiredTxns() *ExpiredTxns {
	return &ExpiredTxns{}
}

// Add records a retirement at the current TimeTick.
func (t *ExpiredTxns) Add(id message.TxnID) {
	t.AddAt(id, t.timeTick)
}

// AddAt records a retirement at the monotonic WAL TimeTick without renewing a duplicate.
func (t *ExpiredTxns) AddAt(id message.TxnID, ts uint64) {
	t.timeTick = max(t.timeTick, ts)
	if t.entries == nil {
		t.entries = make(map[message.TxnID]*list.Element)
	}
	if _, ok := t.entries[id]; !ok {
		t.entries[id] = t.order.PushBack(expiredTxn{id: id, timeTick: t.timeTick})
	}
	t.Advance(t.timeTick)
}

// Remove discards a superseded outcome.
func (t *ExpiredTxns) Remove(id message.TxnID) {
	if entry, ok := t.entries[id]; ok {
		t.order.Remove(entry)
		delete(t.entries, id)
	}
}

// Contains applies the configured bounds before checking membership.
func (t *ExpiredTxns) Contains(id message.TxnID) bool {
	t.Advance(t.timeTick)
	_, ok := t.entries[id]
	return ok
}

// Advance ages records against a monotonically increasing TimeTick.
func (t *ExpiredTxns) Advance(ts uint64) {
	t.timeTick = max(t.timeTick, ts)
	if t.order.Len() == 0 {
		return
	}
	cfg := &paramtable.Get().StreamingCfg
	limit := max(0, cfg.TxnTombstoneMaxCount.GetAsInt())
	lifetime := cfg.TxnTombstoneMaxLifetime.GetAsDurationByParse()
	for first := t.order.Front(); first != nil; first = t.order.Front() {
		entry := first.Value.(expiredTxn)
		if t.order.Len() <= limit && lifetime > 0 &&
			tsoutil.AddPhysicalDurationOnTs(entry.timeTick, lifetime) > t.timeTick {
			break
		}
		t.Remove(entry.id)
	}
}

// ForEach visits retained records from oldest to newest with their original retirement timestamps.
func (t *ExpiredTxns) ForEach(visit func(message.TxnID, uint64)) {
	for e := t.order.Front(); e != nil; e = e.Next() {
		record := e.Value.(expiredTxn)
		visit(record.id, record.timeTick)
	}
}

// Clone copies the retirement history and its clock at the startup barrier.
func (t *ExpiredTxns) Clone() *ExpiredTxns {
	if t == nil {
		return nil
	}
	clone := &ExpiredTxns{timeTick: t.timeTick, entries: make(map[message.TxnID]*list.Element, len(t.entries))}
	t.ForEach(func(id message.TxnID, ts uint64) {
		clone.entries[id] = clone.order.PushBack(expiredTxn{id: id, timeTick: ts})
	})
	return clone
}
