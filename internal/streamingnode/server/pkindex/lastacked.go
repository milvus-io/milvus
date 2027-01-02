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

package pkindex

import (
	"container/heap"
	"math"
)

// LastAcked returns the time tick through which the primary key indexes of
// this pchannel are committed. A vchannel without unpublished writes does not
// hold it back. It returns math.MaxUint64 while the pchannel never had an
// Index: nothing holds the WAL checkpoint back. After Close it returns the
// value of the close: the indexes are detached, but their uncommitted writes
// are not committed by that.
//
// The value is min(lastObserved, LastCommittedTimeTick of every dirty
// Index). An Index is dirty when it has writes since its last rotate, frozen
// generations, or a pending handover. A clean Index follows lastObserved:
// every write the observe applied to it is committed.
//
// The value does not go down while the pchannel has an index: LastAcked
// keeps the largest value it returned in lastAckedMax and never returns less.
// The clamp never reports too much. Every returned value is at most the
// lastObserved of that time. Apply adds an Index to the heap inside the
// observe, before the observe moves lastObserved past the write, so every
// write with a time tick at or below lastObserved either put its Index in
// the heap already or is committed. An Index that joins the heap with a key
// below lastAckedMax therefore has only writes above lastAckedMax, and
// lastAckedMax stays a safe answer.
func (c *PChannelIndexManager) LastAcked() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.hadIndex {
		return math.MaxUint64
	}
	if c.closed {
		return c.lastAckedMax
	}
	v := c.lastAckedLocked()
	if v < c.lastAckedMax {
		return c.lastAckedMax
	}
	c.lastAckedMax = v
	return v
}

// lastAckedUnclamped returns LastAcked without the clamp to lastAckedMax, and
// does not change lastAckedMax. The caller makes sure that the PChannelIndexManager has an index.
func (c *PChannelIndexManager) lastAckedUnclamped() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastAckedLocked()
}

// dirtyMinUnclamped returns the minimum LastCommittedTimeTick among dirty
// active indexes, capped by lastObserved, and false when no active index is
// dirty. Backfill pins are deliberately excluded so a long-running backfill on
// one vchannel does not trigger spurious stall handovers on unrelated dirty
// indexes.
func (c *PChannelIndexManager) dirtyMinUnclamped() (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k, ok := c.dirty.min()
	if !ok {
		return 0, false
	}
	v := c.lastObserved.Load()
	if k < v {
		return k, true
	}
	return v, true
}

// lastAckedReadOnly returns the same value LastAcked would return without
// mutating lastAckedMax, for observability.
func (c *PChannelIndexManager) lastAckedReadOnly() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.hadIndex {
		return math.MaxUint64
	}
	if c.closed {
		return c.lastAckedMax
	}
	return max(c.lastAckedMax, c.lastAckedLocked())
}

// lastAckedLocked computes LastAcked from the heap, without the clamp. The
// caller holds mu.
//
// The value is min(lastObserved, the smallest key of the heap). In normal
// operation the key is at most lastObserved: it is the covered time tick of
// a handover, read from lastObserved. During the replay of the WAL recovery
// the two can cross. lastObserved starts at the global checkpoint of the
// pchannel, and the install of the recovery sets the lastCommittedTimeTick
// of an Index from the checkpoint of its manifest, which can be above the
// global checkpoint when another vchannel held it back. An Index that joins
// the heap then has a key above lastObserved, and the answer must still be
// lastObserved: the messages of the other vchannels between the two are not
// in the engines yet.
func (c *PChannelIndexManager) lastAckedLocked() uint64 {
	v := c.lastObserved.Load()
	if k, ok := c.dirty.min(); ok && k < v {
		v = k
	}
	return v
}

// The dirty Indexes are kept in a min-heap by LastCommittedTimeTick.
// Membership changes at three places:
//
//   - The first write after the dirty flag is cleared adds the Index
//     (trackDirty, from Apply). The observe sets the flag first, in
//     Index.Apply, and then takes mu.
//   - The end of every handover and of the manifest lookup refreshes the Index
//     (refreshDirty). It reads the flag under mu. If it reads false, no
//     write set the flag yet, and that write adds the Index later. If it
//     reads true, the Index stays. So a dirty Index is never left out.
//   - Remove and Close delete the Index.
//
// The heap key is the LastCommittedTimeTick at the last refresh. The real
// value only goes up between refreshes, so the key is a lower bound and the
// result errs on the safe side.

// trackDirty adds idx to the heap after its first write since the dirty flag
// was cleared. Apply calls it when Index.Apply reports that write.
func (c *PChannelIndexManager) trackDirty(idx *Index) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.attachedLocked(idx) || c.dirty.contains(idx) {
		return
	}
	c.dirty.update(idx, idx.LastCommittedTimeTick())
}

// refreshDirty removes idx from the heap when it is no longer dirty, and
// otherwise updates its key. While a promoted backfilled Index still has an
// unsatisfied post-activation truncation floor (for example after an earlier
// size/L0 handover committed below flushTargetTT), it stays marked dirty so
// the explicit flush at flushTargetTT still fires on a quiet vchannel.
func (c *PChannelIndexManager) refreshDirty(idx *Index) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.attachedLocked(idx) {
		return
	}
	if floor, ok := c.postActivateTruncateFloors[idx.vchannel]; ok &&
		floor.indexID == idx.indexID &&
		idx.LastCommittedTimeTick() < floor.flushTargetTT {
		idx.markDirty()
	}
	if !idx.dirty() {
		c.dirty.remove(idx)
		return
	}
	c.dirty.update(idx, idx.LastCommittedTimeTick())
}

// dirtyIndexes returns the members of the heap: the dirty Indexes of the
// pchannel. The driver picks its handover candidates from them, so a step
// costs the number of dirty Indexes, not the number of Indexes.
func (c *PChannelIndexManager) dirtyIndexes() []*Index {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dirty.members()
}

// dirtyTracker is a min-heap of dirty Indexes by their key, the
// LastCommittedTimeTick at the last refresh. It keeps the position of every
// member itself, so an Index carries nothing of the heap. The
// PChannelIndexManager guards it with mu.
type dirtyTracker struct {
	items []dirtyItem
	pos   map[*Index]int
}

type dirtyItem struct {
	idx *Index
	key uint64
}

// contains reports whether idx is a member.
func (t *dirtyTracker) contains(idx *Index) bool {
	_, ok := t.pos[idx]
	return ok
}

// update sets the key of idx, and adds idx when it is not a member.
func (t *dirtyTracker) update(idx *Index, key uint64) {
	if i, ok := t.pos[idx]; ok {
		t.items[i].key = key
		heap.Fix(t, i)
		return
	}
	heap.Push(t, dirtyItem{idx: idx, key: key})
}

// remove deletes idx if it is a member.
func (t *dirtyTracker) remove(idx *Index) {
	if i, ok := t.pos[idx]; ok {
		heap.Remove(t, i)
	}
}

// min returns the smallest key, and false when the heap is empty.
func (t *dirtyTracker) min() (uint64, bool) {
	if len(t.items) == 0 {
		return 0, false
	}
	return t.items[0].key, true
}

// members returns the Indexes in the heap, in no particular order.
func (t *dirtyTracker) members() []*Index {
	out := make([]*Index, len(t.items))
	for i, it := range t.items {
		out[i] = it.idx
	}
	return out
}

// heap.Interface. Only the methods above call it.

func (t *dirtyTracker) Len() int           { return len(t.items) }
func (t *dirtyTracker) Less(i, j int) bool { return t.items[i].key < t.items[j].key }

func (t *dirtyTracker) Swap(i, j int) {
	t.items[i], t.items[j] = t.items[j], t.items[i]
	t.pos[t.items[i].idx] = i
	t.pos[t.items[j].idx] = j
}

func (t *dirtyTracker) Push(x any) {
	it := x.(dirtyItem)
	if t.pos == nil {
		t.pos = make(map[*Index]int)
	}
	t.pos[it.idx] = len(t.items)
	t.items = append(t.items, it)
}

func (t *dirtyTracker) Pop() any {
	n := len(t.items)
	it := t.items[n-1]
	t.items[n-1] = dirtyItem{}
	t.items = t.items[:n-1]
	delete(t.pos, it.idx)
	return it
}
