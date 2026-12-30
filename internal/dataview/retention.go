package dataview

import (
	"maps"
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

func populateVersionIndexes(entry *versionEntry) {
	entry.transformStarts = make(map[string]uint64, len(entry.view.GetShards()))
	entry.manifestVersions = make(map[int64]int64)
	for _, shard := range entry.view.GetShards() {
		entry.transformStarts[shard.GetVchannel()] = transformStart(shard)
		for _, partition := range shard.GetPartitions() {
			versions := partition.GetSegmentManifestVersions()
			for i, id := range partition.GetSegmentIds() {
				// Zero is a retained legacy segment, including during V2 -> V3 migration.
				var version int64
				if i < len(versions) {
					version = versions[i]
				}
				entry.manifestVersions[id] = version
			}
		}
	}
}

func (state *collectionState) putVersionLocked(entry *versionEntry) {
	version := entry.view.GetDataVersion()
	state.versions[protoVersionToStruct(version)] = entry
	if state.oldest == nil || compareDataVersion(version, state.oldest.view.GetDataVersion()) <= 0 {
		state.oldest = entry
	}
}

func (state *collectionState) recomputeOldestLocked() {
	state.oldest = nil
	for _, entry := range state.versions {
		if state.oldest == nil || compareDataVersion(entry.view.GetDataVersion(), state.oldest.view.GetDataVersion()) < 0 {
			state.oldest = entry
		}
	}
}

func (m *dataViewManager) collectionStates() []*collectionState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Collect(maps.Values(m.states))
}

func (m *dataViewManager) allRetainedStates() []*collectionState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	states := make([]*collectionState, 0, len(m.states)+len(m.detached))
	for _, state := range m.states {
		states = append(states, state)
	}
	for state := range m.detached {
		states = append(states, state)
	}
	return states
}

// Snapshot only immutable map references. Never call into SegmentMeta with
// state.mu held. Even temporary tombstones can become acquirable on a failed drop.
func (state *collectionState) retainedManifests() ([]map[int64]int64, bool) {
	if !state.mu.TryLock() {
		return nil, false
	}
	defer state.mu.Unlock()
	versions := make([]map[int64]int64, 0, len(state.versions))
	for _, entry := range state.versions {
		if state.dropped && entry.refs.count == 0 {
			continue
		}
		versions = append(versions, entry.manifestVersions)
	}
	return versions, true
}

// ReferencedSegmentsNonBlocking also reports collections whose lineage could
// not be sampled. Unknown owners must be retained if any collection was busy.
func (m *dataViewManager) ReferencedSegmentsNonBlocking() (segments, busyCollections map[int64]struct{}) {
	segments, busyCollections = make(map[int64]struct{}), make(map[int64]struct{})
	for _, state := range m.allRetainedStates() {
		versions, ok := state.retainedManifests()
		if !ok {
			busyCollections[state.id] = struct{}{}
			continue
		}
		for _, manifests := range versions {
			for id := range manifests {
				segments[id] = struct{}{}
			}
		}
	}
	return segments, busyCollections
}

// F = min(W, A) never decreases, so the oldest retained DataVersion suffices.
func (m *dataViewManager) MinTransformStart(collectionID int64, vchannel string) (uint64, bool, bool) {
	state := m.getState(collectionID)
	if state == nil {
		return 0, false, false
	}
	if !state.mu.TryLock() {
		return 0, false, true
	}
	defer state.mu.Unlock()
	if state.oldest == nil {
		return 0, false, false
	}
	ts, ok := state.oldest.transformStarts[vchannel]
	return ts, ok, false
}

func (m *dataViewManager) MinManifestVersion(collectionID, segmentID int64) (int64, bool, bool) {
	state := m.getState(collectionID)
	if state == nil {
		return 0, false, false
	}
	if !state.mu.TryLock() {
		return 0, false, true
	}
	defer state.mu.Unlock()
	if len(state.versions) == 1 && state.latest != nil {
		v, ok := state.latest.manifestVersions[segmentID]
		return v, ok, false
	}
	var minimum int64
	var found bool
	for _, entry := range state.versions {
		if v, ok := entry.manifestVersions[segmentID]; ok && (!found || v < minimum) {
			minimum, found = v, true
		}
	}
	return minimum, found, false
}

// HasLaggingManifest checks one collection, or all collections for an orphan
// without an owner. Each distinct segment needs at most one current lookup.
func (m *dataViewManager) HasLaggingManifest(collectionID int64, currentVersion func(int64) (int64, bool)) bool {
	lagging := func(state *collectionState) bool {
		versions, ok := state.retainedManifests()
		if !ok {
			return true
		}
		var cache map[int64]int64
		if len(versions) > 1 {
			cache = make(map[int64]int64)
		}
		for _, manifests := range versions {
			for id, v := range manifests {
				current, seen := cache[id]
				if !seen {
					var found bool
					current, found = currentVersion(id)
					if !found {
						return true
					}
					if cache != nil {
						cache[id] = current
					}
				}
				if v != current {
					return true
				}
			}
		}
		return false
	}
	if collectionID >= 0 {
		state := m.getState(collectionID)
		return state != nil && lagging(state)
	}
	for _, state := range m.collectionStates() {
		if lagging(state) {
			return true
		}
	}
	return false
}

// DataViewRetention returns each VChannel's exclusive Transform start on the
// requested PChannel. On contention the caller keeps its previous frontier.
func (m *dataViewManager) DataViewRetention(pchannel string) map[string]uint64 {
	frontiers := make(map[string]uint64)
	for _, state := range m.collectionStates() {
		if !state.mu.TryLock() {
			continue
		}
		if state.oldest != nil {
			for channel, start := range state.oldest.transformStarts {
				if funcutil.ToPhysicalChannel(channel) == pchannel {
					frontiers[channel] = start
				}
			}
		}
		state.mu.Unlock()
	}
	return frontiers
}
