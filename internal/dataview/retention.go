package dataview

import (
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

// DataViewRetention returns each VChannel's exclusive Transform start on the
// requested PChannel; it does not aggregate unrelated channels.
func (m *dataViewManager) DataViewRetention(pchannel string) map[string]uint64 {
	m.mu.RLock()
	states := make([]*collectionState, 0, len(m.states))
	for _, state := range m.states {
		states = append(states, state)
	}
	m.mu.RUnlock()

	frontiers := make(map[string]uint64)
	for _, state := range states {
		if !state.mu.TryLock() {
			// A flush may hold this lock across catalog I/O. Omit the collection:
			// the caller keeps its previous (monotonic) frontier or origin pin.
			continue
		}
		for _, shard := range state.oldestRetainedShardsLocked() {
			if funcutil.ToPhysicalChannel(shard.GetVchannel()) == pchannel {
				frontiers[shard.GetVchannel()] = transformStart(shard)
			}
		}
		state.mu.Unlock()
	}
	return frontiers
}

// L0Retention takes one snapshot per collection for a segment GC sweep.
// Missing shards and zero cursors give no permission to reclaim a delete.
func (m *dataViewManager) L0Retention(collectionID int64) (map[string]uint64, bool) {
	m.mu.RLock()
	state, readers := m.states[collectionID], m.dropped[collectionID]
	m.mu.RUnlock()
	if state == nil {
		return nil, readers == nil || readers.Load() == 0
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	shards := state.oldestRetainedShardsLocked()
	floors := make(map[string]uint64, len(shards))
	for _, shard := range shards {
		floors[shard.GetVchannel()] = transformStart(shard)
	}
	return floors, false
}

// F = min(W, A) never decreases. The oldest retained version gives the
// minimum for each shard. Include temporary tombstones because a failed
// catalog deletion can make those versions acquirable again.
func (s *collectionState) oldestRetainedShardsLocked() []*viewpb.DataViewOfShard {
	var oldest *versionEntry
	for _, entry := range s.versions {
		if oldest == nil || compareDataVersion(entry.view.GetDataVersion(), oldest.view.GetDataVersion()) < 0 {
			oldest = entry
		}
	}
	if oldest == nil {
		return nil
	}
	return oldest.view.GetShards()
}
