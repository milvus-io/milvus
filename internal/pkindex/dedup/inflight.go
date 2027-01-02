// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dedup

import (
	"context"
	"slices"
	"sync"

	"github.com/milvus-io/milvus/internal/pkindex/codec"
)

// inflightSet holds the writes of one vchannel that were decided but are not
// yet applied to the engine by observe. It answers the latest logical state of
// each exact primary key (KindPut at PartitionID, or KindDelete tombstoned) and
// doubles as the exact primary key lock of the write path.
//
// One mutex guards the whole set. It is held only while a map or a time tick is
// read or changed, never across an append or a wait.
//
// Two ordering rules make the set and the engine together complete: every
// appended write is in the set, in the engine, or in both.
//   - Rule A (observe): write the engine first, then remove the entries.
//   - Rule B (writer): check the set first, then the engine.
//
// A miss in the set means the entry was removed, so the engine was written before
// the removal, so the engine probe that follows finds the latest state.
//
// A write leaves the set when observe has passed its time tick. Observe raises
// the observed time tick and removes entries under the mutex, and a writer sets
// its time tick and reads the observed time tick under the mutex, so the side
// that comes second removes the write.

// keyEntry is one write's slot in a key's FIFO queue.
// partID, hasExpireAt, and expireAtUs are interpreted only when w.kind == KindPut,
// avoiding any magic sentinel.
type keyEntry struct {
	w           *inflightWrite
	partID      int64
	hasExpireAt bool
	expireAtUs  int64
}

// keyQueue stores the FIFO write queue for one exact PK with two cursors:
//
//	items[head : pending]       — committed writes (w.tt > 0), strictly ascending w.tt
//	items[pending : len(items)] — pending writes (w.tt == 0), waiting in FIFO order
//
// Invariant: 0 <= head <= pending <= len(items).
//
// Because every pending write waits in waitAhead until every earlier write on
// the same key has either committed (advancing pending) or aborted (removing
// itself), once a write w finishes waitAhead it sits at items[pending]. Its
// immediate newest predecessor is items[pending-1] in O(1) when pending > head,
// or absent (fall through to engine) when pending == head.
type keyQueue struct {
	items   []keyEntry
	head    int
	pending int
}

func (q keyQueue) active() []keyEntry {
	return q.items[q.head:]
}

func (q keyQueue) len() int {
	return len(q.items) - q.head
}

type inflightSet struct {
	mu sync.Mutex
	// keys is nil when empty, because a Go map never shrinks after deletes.
	keys map[PK]keyQueue // exact PK -> writes in registration order
	// observed is the highest time tick that observe has applied to the engine.
	observed uint64
	// raised is closed and replaced by nil when observed rises, which wakes the
	// waits of waitObserved. It is nil while nobody waits.
	raised chan struct{}
}

// inflightWrite is one write of one or more distinct PKs. All keys of the write share it.
type inflightWrite struct {
	kind WriteKind // immutable after construction: KindPut or KindDelete
	// keys holds the distinct PKs registered for this write, in request order.
	// Immutable while pending; cleared to nil once committed or aborted so GC
	// can reclaim the slice early (post-commit observe pops by message PKs).
	keys []PK
	// tt is 0 while pending (holding the lock of its keys), >0 after commit.
	// Guarded by inflightSet.mu.
	tt uint64
	// done is closed after tt is set (commit/commitSubset) or w is removed (abort).
	done chan struct{}
}

// inflightState is the logical state of one PK according to its immediate
// committed predecessor in inflightSet.
type inflightState struct {
	kind        WriteKind // KindPut (present at partID) or KindDelete (absent / tombstoned)
	partID      int64
	hasExpireAt bool
	expireAtUs  int64
}

// enqueue adds one write of pks to the end of the queue of each exact PK in one
// atomic step and returns it with the pending writes ahead of it.
//
// Passing duplicate PKs in pks is detected in O(1), rolls back partial
// registrations under s.mu, and returns errDuplicatePK without deadlocking.
//
// TODO: lock escalation, a vchannel-wide exclusion for a write above some number
// of keys, is open, and so is the threshold (write-path.md, open items).
// TODO: the total budget of the set and the back pressure above it are open.
func (s *inflightSet) enqueue(kind WriteKind, pks []PK, partIDs []int64, expirations []Expiration) (*inflightWrite, []*inflightWrite, error) {
	keys := slices.Clone(pks)
	w := &inflightWrite{kind: kind, keys: keys, done: make(chan struct{})}

	// A key without other writes, the common case, gets a queue of one slot of
	// this array, so a write allocates once and not once per key. Each slot has
	// capacity 1, so an append to a queue never writes into its neighbor.
	slots := make([]keyEntry, len(keys))
	singlePart := kind == KindPut && len(partIDs) == 1
	var ahead []*inflightWrite

	s.mu.Lock()
	for i, pk := range keys {
		q := s.keys[pk]
		if q.len() == 0 {
			q = keyQueue{items: slots[i : i : i+1]}
		} else {
			last := q.items[len(q.items)-1].w
			if last == w {
				// Duplicate PK in request: roll back keys[:i] cleanly.
				for j := 0; j < i; j++ {
					s.removeKeyLocked(keys[j], w)
				}
				w.keys = nil
				s.mu.Unlock()
				return nil, nil, errDuplicatePK
			}
			// Completed entries (tt > 0) always precede pending entries (tt == 0)
			// because a later write waits in waitAhead before setting tt.
			if last.tt == 0 && !slices.Contains(ahead, last) {
				ahead = append(ahead, last)
			}
		}
		if s.keys == nil {
			s.keys = make(map[PK]keyQueue)
		}
		var partID int64
		var hasExpireAt bool
		var expireAtUs int64
		if kind == KindPut {
			if singlePart {
				partID = partIDs[0]
			} else if i < len(partIDs) {
				partID = partIDs[i]
			}
			if i < len(expirations) {
				hasExpireAt = expirations[i].HasExpireAt
				expireAtUs = expirations[i].ExpireAtUs
			}
		}
		q.items = append(q.items, keyEntry{
			w:           w,
			partID:      partID,
			hasExpireAt: hasExpireAt,
			expireAtUs:  expireAtUs,
		})
		s.keys[pk] = q
	}
	s.mu.Unlock()
	return w, ahead, nil
}

// waitAhead blocks until every write in ahead is committed or aborted. When ctx
// ends first, w keeps its place in line until those writes are done and is
// removed after them: a later write that found w waits only for w, not for the
// writes w was waiting for.
func (s *inflightSet) waitAhead(ctx context.Context, w *inflightWrite, ahead []*inflightWrite) error {
	for _, e := range ahead {
		select {
		case <-e.done:
		case <-ctx.Done():
			go func() {
				for _, e := range ahead {
					<-e.done
				}
				s.abort(w)
			}()
			return ctx.Err()
		}
	}
	return nil
}

// statesAhead returns the immediate committed predecessor state for each PK of w
// that has at least one committed write ahead of w (or nil when none has), along
// with the conservative observed time tick read under the same mutex.
//
// Precondition: waitAhead has returned nil for w, so w sits at q.items[q.pending]
// in every key's queue and q.items[q.pending-1] (when pending > head) is its
// exact newest predecessor in O(1).
func (s *inflightSet) statesAhead(w *inflightWrite, ttlMode TTLMode, ttlSeconds int64) (map[PK]inflightState, uint64) {
	var states map[PK]inflightState
	s.mu.Lock()
	defer s.mu.Unlock()
	observedTT := s.observed
	for _, pk := range w.keys {
		q, ok := s.keys[pk]
		if !ok || q.pending >= len(q.items) || q.items[q.pending].w != w {
			panic("primary key index inflight queue invariant violated on statesAhead")
		}
		if q.pending > q.head {
			pred := q.items[q.pending-1]
			if states == nil {
				states = make(map[PK]inflightState)
			}
			st := inflightState{
				kind:        pred.w.kind,
				partID:      pred.partID,
				hasExpireAt: pred.hasExpireAt,
				expireAtUs:  pred.expireAtUs,
			}
			if pred.w.kind == KindPut && ttlMode == TTLModeCollectionSeconds && pred.w.tt > 0 {
				st.hasExpireAt = true
				st.expireAtUs = codec.ExpireAtUsFromTimeTick(pred.w.tt, ttlSeconds)
			}
			states[pk] = st
		}
	}
	return states, observedTT
}

// commit records the time tick of w after its append returned and wakes the
// writes that wait for it. When observe already passed tt, observe may have
// skipped w, so w removes itself.
func (s *inflightSet) commit(w *inflightWrite, tt uint64) {
	s.mu.Lock()
	w.tt = tt
	if tt <= s.observed {
		s.removeLocked(w)
	} else {
		for _, pk := range w.keys {
			s.markCommittedLocked(pk, w)
		}
	}
	w.keys = nil
	s.mu.Unlock()
	close(w.done)
}

// commitSubset commits only w.keys[keepIndices] at tt (where keepIndices are
// strictly ascending indices into w.keys) and immediately removes all unmatched
// keys from inflightSet. If observe already passed tt, ALL original w.keys
// (both matched and unmatched) are removed.
func (s *inflightSet) commitSubset(w *inflightWrite, keepIndices []int, tt uint64) {
	if len(keepIndices) == 0 {
		s.abort(w)
		return
	}
	if len(keepIndices) == len(w.keys) {
		s.commit(w, tt)
		return
	}
	s.mu.Lock()
	w.tt = tt
	if tt <= s.observed {
		s.removeLocked(w)
	} else {
		k := 0
		for i, pk := range w.keys {
			if k < len(keepIndices) && i == keepIndices[k] {
				s.markCommittedLocked(pk, w)
				k++
			} else {
				s.removeKeyLocked(pk, w)
			}
		}
	}
	w.keys = nil
	s.mu.Unlock()
	close(w.done)
}

// abort drops a pending write that is known not to be in the WAL.
func (s *inflightSet) abort(w *inflightWrite) {
	s.mu.Lock()
	s.removeLocked(w)
	w.keys = nil
	s.mu.Unlock()
	close(w.done)
}

// observe is called after every write up to tt was applied to the engine
// (rule A). pks are the keys of the write at tt, none for a time tick that
// writes no key. Duplicate PKs in pks (e.g. Upsert V2 with companion delete)
// are handled idempotently in O(1) without sorting or allocation.
func (s *inflightSet) observe(tt uint64, pks []PK) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.raiseObservedLocked(tt)
	for _, pk := range pks {
		q, ok := s.keys[pk]
		if !ok {
			continue
		}
		// Because writers on the same key are strictly serialized FIFO before
		// TimeTick allocation, committed entries with w.tt <= tt form a
		// contiguous prefix of items[head:pending].
		oldHead := q.head
		for q.head < q.pending && q.items[q.head].w.tt <= tt {
			q.head++
		}
		if q.head == oldHead {
			continue
		}
		clear(q.items[oldHead:q.head])
		s.setQueue(pk, q)
	}
}

// raiseObservedLocked stores tt as the observed time tick unless it is lower,
// and wakes the waits of waitObserved.
func (s *inflightSet) raiseObservedLocked(tt uint64) {
	if tt > s.observed {
		s.observed = tt
		if s.raised != nil {
			close(s.raised)
			s.raised = nil
		}
	}
}

// waitObserved blocks until the observed time tick is at least tt, ctx ends or
// stop is closed.
func (s *inflightSet) waitObserved(ctx context.Context, tt uint64, stop <-chan struct{}, vchannel string) error {
	for {
		s.mu.Lock()
		if s.observed >= tt {
			s.mu.Unlock()
			return nil
		}
		if s.raised == nil {
			s.raised = make(chan struct{})
		}
		raised := s.raised
		s.mu.Unlock()
		select {
		case <-raised:
		case <-ctx.Done():
			return ctx.Err()
		case <-stop:
			return errClosed(vchannel)
		}
	}
}

func (s *inflightSet) observedTimeTick() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.observed
}

// len returns the number of key entries in the set.
func (s *inflightSet) len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, q := range s.keys {
		n += q.len()
	}
	return n
}

func (s *inflightSet) markCommittedLocked(pk PK, w *inflightWrite) {
	q, ok := s.keys[pk]
	if !ok || q.pending >= len(q.items) || q.items[q.pending].w != w {
		panic("primary key index inflight queue invariant violated on commit")
	}
	q.pending++
	s.keys[pk] = q
}

// removeLocked drops w from the queue of each of its keys that still holds it.
func (s *inflightSet) removeLocked(w *inflightWrite) {
	for _, pk := range w.keys {
		s.removeKeyLocked(pk, w)
	}
}

func (s *inflightSet) removeKeyLocked(pk PK, w *inflightWrite) {
	q, ok := s.keys[pk]
	if !ok {
		return
	}
	idx := -1
	if q.pending < len(q.items) && q.items[q.pending].w == w {
		idx = q.pending
	} else {
		for j := q.head; j < len(q.items); j++ {
			if q.items[j].w == w {
				idx = j
				break
			}
		}
	}
	if idx < 0 {
		return
	}
	if idx == q.head {
		q.items[q.head] = keyEntry{}
		q.head++
		if q.pending < q.head {
			q.pending = q.head
		}
	} else {
		copy(q.items[idx:], q.items[idx+1:])
		q.items[len(q.items)-1] = keyEntry{}
		q.items = q.items[:len(q.items)-1]
		if idx < q.pending {
			q.pending--
		}
	}
	s.setQueue(pk, q)
}

func (s *inflightSet) setQueue(pk PK, q keyQueue) {
	rem := q.len()
	if rem == 0 {
		delete(s.keys, pk)
		if len(s.keys) == 0 {
			s.keys = nil
		}
		return
	}
	// Compact once the discarded prefix grows large so steady hot-key traffic
	// does not pin an unbounded backing array.
	if q.head >= 64 && q.head*2 >= len(q.items) {
		compacted := make([]keyEntry, rem)
		copy(compacted, q.active())
		q.items = compacted
		q.pending -= q.head
		q.head = 0
	}
	s.keys[pk] = q
}
