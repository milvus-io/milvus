package dataview

import (
	"maps"
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

// RetainedDataViewProtection is a detached snapshot for one DataCoord GC sweep.
// Membership and delete coverage include every acquirable version. Only live
// readers pin historical files, so keeping unreferenced versions does not
// indefinitely postpone reclamation of old index builds.
type RetainedDataViewProtection struct {
	Segments                   map[int64]struct{}
	PinnedManifestVersions     map[int64][]int64
	MinRetainedTransformStarts map[string]uint64
	BusyCollections            map[int64]struct{}

	// Revalidate queued deletes in O(retained versions), without re-walking
	// every segment in the cluster for each file.
	manager *dataViewManager
	pins    map[*versionRefCounter]struct{}
}

func (m *dataViewManager) SnapshotGCProtection() RetainedDataViewProtection {
	protection := RetainedDataViewProtection{
		manager:                    m,
		pins:                       make(map[*versionRefCounter]struct{}),
		Segments:                   make(map[int64]struct{}),
		PinnedManifestVersions:     make(map[int64][]int64),
		MinRetainedTransformStarts: make(map[string]uint64),
		BusyCollections:            make(map[int64]struct{}),
	}
	m.mu.RLock()
	states := slices.Collect(maps.Values(m.states))
	m.mu.RUnlock()

	// Published views are immutable. Sample ref counts under the lock, then
	// walk the (potentially large) segment lists outside the critical section.
	type retainedView struct {
		view   *viewpb.DataViewOfCollection
		pinned bool
	}
	var retained []retainedView
	for _, state := range states {
		if !state.mu.TryLock() {
			protection.BusyCollections[state.id] = struct{}{}
			continue
		}
		retained = retained[:0]
		for _, entry := range state.versions {
			if !entry.isTombstone {
				if entry.refs.count > 0 {
					protection.pins[entry.refs] = struct{}{}
				}
				retained = append(retained, retainedView{entry.view, entry.refs.count > 0})
			}
		}
		state.mu.Unlock()
		for _, entry := range retained {
			for _, shard := range entry.view.GetShards() {
				protection.addShard(shard, entry.pinned)
			}
		}
	}
	for _, versions := range protection.PinnedManifestVersions {
		slices.Sort(versions)
	}
	return protection
}

func (p RetainedDataViewProtection) addShard(shard *viewpb.DataViewOfShard, pinned bool) {
	channel, start := shard.GetVchannel(), transformStart(shard)
	if prev, ok := p.MinRetainedTransformStarts[channel]; !ok || start < prev {
		p.MinRetainedTransformStarts[channel] = start
	}
	for _, partition := range shard.GetPartitions() {
		versions := partition.GetSegmentManifestVersions()
		for i, id := range partition.GetSegmentIds() {
			p.Segments[id] = struct{}{}
			if pinned && i < len(versions) && versions[i] > 0 && !slices.Contains(p.PinnedManifestVersions[id], versions[i]) {
				p.PinnedManifestVersions[id] = append(p.PinnedManifestVersions[id], versions[i])
			}
		}
	}
}

// CoversPins reports whether the sweep still includes every active reader.
// Releasing a reference is safe. A new reference to a previously unpinned
// version requires fresh manifest checks on the next pass. Negative IDs are
// for orphan scans that cannot attribute an object to one collection.
func (p RetainedDataViewProtection) CoversPins(collectionID int64) bool {
	if _, busy := p.BusyCollections[collectionID]; busy || (collectionID < 0 && len(p.BusyCollections) != 0) {
		return false
	}
	if p.manager == nil {
		return true
	}
	covered := func(state *collectionState) bool {
		if !state.mu.TryLock() {
			return false
		}
		defer state.mu.Unlock()
		for _, entry := range state.versions {
			if !entry.isTombstone && entry.refs.count > 0 {
				if _, ok := p.pins[entry.refs]; !ok {
					return false
				}
			}
		}
		return true
	}
	if collectionID >= 0 {
		state := p.manager.getState(collectionID)
		return state == nil || covered(state)
	}
	p.manager.mu.RLock()
	defer p.manager.mu.RUnlock()
	for _, state := range p.manager.states {
		if !covered(state) {
			return false
		}
	}
	return true
}

// DataViewRetention returns each VChannel's exclusive Transform start on the
// requested PChannel; it does not aggregate unrelated channels.
// F never decreases across DataVersions, so only the oldest retained version
// of each collection is needed. Include temporary tombstones: catalog deletion
// can still fail and make those versions acquirable again.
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
		var oldest *versionEntry
		for _, entry := range state.versions {
			if oldest == nil || compareDataVersion(entry.view.GetDataVersion(), oldest.view.GetDataVersion()) < 0 {
				oldest = entry
			}
		}
		if oldest == nil {
			// No snapshot yet. The caller keeps the channel's local origin pin.
			state.mu.Unlock()
			continue
		}
		for _, shard := range oldest.view.GetShards() {
			if funcutil.ToPhysicalChannel(shard.GetVchannel()) == pchannel {
				frontiers[shard.GetVchannel()] = transformStart(shard)
			}
		}
		state.mu.Unlock()
	}
	return frontiers
}
