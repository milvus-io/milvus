package meta

import "sync"

// MaterializedViewBackfills protects inputs that have no manifest revision
// and output files that can exist before their SegmentInfo. These short reads
// also run under DataView and segment locks. Never call back into either here.
type MaterializedViewBackfills struct {
	mu     sync.RWMutex
	bounds map[int64]map[string]uint64
	files  map[int64]map[int64]struct{}
	holds  map[int64]int
}

func (b *MaterializedViewBackfills) Begin(target int64, bounds map[string]uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.bounds == nil {
		b.bounds = make(map[int64]map[string]uint64)
	}
	b.bounds[target] = bounds
}

func (b *MaterializedViewBackfills) Bounds(target int64) map[string]uint64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.bounds[target]
}

func (b *MaterializedViewBackfills) Pending(target int64) bool {
	return b.Bounds(target) != nil
}

// PendingTargets captures the collections whose partition-level LOBs may
// still be missing from the registered manifests at the start of a GC pass.
func (b *MaterializedViewBackfills) PendingTargets() []int64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	ids := make([]int64, 0, len(b.bounds))
	for id := range b.bounds {
		ids = append(ids, id)
	}
	return ids
}

func (b *MaterializedViewBackfills) Hold(target, segment int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.files == nil {
		b.files = make(map[int64]map[int64]struct{})
		b.holds = make(map[int64]int)
	}
	if b.files[target] == nil {
		b.files[target] = make(map[int64]struct{})
	}
	if _, ok := b.files[target][segment]; !ok {
		b.files[target][segment] = struct{}{}
		b.holds[segment]++
	}
}

func (b *MaterializedViewBackfills) RetainsFile(segment int64) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.holds[segment] != 0
}

func (b *MaterializedViewBackfills) Forget(target, segment int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.files[target][segment]; ok {
		b.forget(target, segment)
	}
}

func (b *MaterializedViewBackfills) forget(target, segment int64) {
	delete(b.files[target], segment)
	b.holds[segment]--
	if b.holds[segment] == 0 {
		delete(b.holds, segment)
	}
}

func (b *MaterializedViewBackfills) Release(target int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for segment := range b.files[target] {
		b.forget(target, segment)
	}
	delete(b.files, target)
	delete(b.bounds, target)
}
