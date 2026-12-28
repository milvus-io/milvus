package dataview

import (
	"iter"
	"maps"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

const maxManifestChanges = 256

// Both maps are immutable and disjoint. Each version can share the base
// without retaining a chain of previous versions.
type manifestIndex struct {
	base  map[int64]int64
	added map[int64]int64
}

func (index manifestIndex) get(id int64) (int64, bool) {
	if v, ok := index.base[id]; ok {
		return v, true
	}
	v, ok := index.added[id]
	return v, ok
}

func (index manifestIndex) all() iter.Seq2[int64, int64] {
	return func(yield func(int64, int64) bool) {
		for id, v := range index.base {
			if !yield(id, v) {
				return
			}
		}
		for id, v := range index.added {
			if !yield(id, v) {
				return
			}
		}
	}
}

func (state *collectionState) indexManifestsLocked(view *viewpb.DataViewOfCollection) manifestIndex {
	added, extends := state.shareMembershipLocked(view)
	if !extends {
		return fullManifestIndex(view)
	}
	previous := state.latest.manifestVersions
	if len(added) == 0 {
		return previous
	}
	if len(added)+len(previous.added) > min(maxManifestChanges, len(previous.base)/8) {
		return fullManifestIndex(view)
	}
	for id := range added {
		if _, exists := previous.get(id); exists {
			return fullManifestIndex(view)
		}
	}
	// Only the new additions are privately owned. Copy the older additions
	// into them so queries on the previous version cannot see new segments.
	maps.Copy(added, previous.added)
	return manifestIndex{base: previous.base, added: added}
}

func fullManifestIndex(view *viewpb.DataViewOfCollection) manifestIndex {
	count := 0
	for _, shard := range view.GetShards() {
		for _, partition := range shard.GetPartitions() {
			count += len(partition.GetSegmentIds())
		}
	}
	base := make(map[int64]int64, count)
	for _, shard := range view.GetShards() {
		for _, partition := range shard.GetPartitions() {
			versions := partition.GetSegmentManifestVersions()
			for i, id := range partition.GetSegmentIds() {
				// A zero revision is retained, including during V2 to V3 migration.
				var version int64
				if i < len(versions) {
					version = versions[i]
				}
				base[id] = version
			}
		}
	}
	return manifestIndex{base: base}
}
