package replica

import (
	"container/list"
	"sync"
)

// DiskBudget accounts for all live segment files on one node. Publication
// order, unlike TimeTicks, is comparable across independent physical WALs.
type DiskBudget struct {
	capacity       int64
	mu             sync.Mutex
	used           int64
	pendingRelease int64
	fifo           list.List
	eviction       sync.Mutex
}

func NewDiskBudget(capacity int64) *DiskBudget {
	return &DiskBudget{capacity: capacity}
}

// add and detach run under the owning buffer's lock. Never take a buffer
// lock while holding mu: a checkpoint may retire a file at any time.
func (d *DiskBudget) add(s *diskSegment, n int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if s.entry == nil {
		s.entry = d.fifo.PushBack(s)
	}
	s.budget = d
	s.charged += n
	d.used += n
}

func (d *DiskBudget) detach(s *diskSegment) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if s.entry != nil {
		d.fifo.Remove(s.entry)
		s.entry = nil
		d.pendingRelease += s.charged
	}
}

func (d *DiskBudget) release(n int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.used -= n
	d.pendingRelease -= n
}

func (d *DiskBudget) evict() {
	d.eviction.Lock()
	defer d.eviction.Unlock()
	d.mu.Lock()
	if d.used-d.pendingRelease <= d.capacity {
		d.mu.Unlock()
		return
	}
	candidates := make([]*diskSegment, 0, d.fifo.Len())
	for e := d.fifo.Front(); e != nil; e = e.Next() {
		candidates = append(candidates, e.Value.(*diskSegment))
	}
	d.mu.Unlock()
	for _, s := range candidates {
		b := s.owner
		b.mu.Lock()
		d.mu.Lock()
		over := d.used-d.pendingRelease > d.capacity
		d.mu.Unlock()
		if !over {
			b.mu.Unlock()
			break
		}
		if s.entry == nil {
			b.mu.Unlock()
			continue
		}
		if b.floor < b.checkpoint && s.after() < b.checkpoint {
			b.disk.evictionDeferred = true
			b.mu.Unlock()
			continue
		}
		b.disk.detach(s)
		b.mu.Unlock()
		s.remove()
	}
}
