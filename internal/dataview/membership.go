package dataview

import (
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// Only this writer, under state.mu, may append to the unused capacity after
// a published prefix. Every published slice has capacity equal to its
// length. No writer is ever reconstructed from an older snapshot.
type membershipWriter struct {
	version    *viewpb.DataVersion
	partitions map[segmentLocation]segmentColumns
}

type segmentColumns struct {
	ids, manifests []int64
	starts         []uint64
}

// extendColumn never overwrites an element visible to an earlier version.
// For a replacement, take ownership of the new private column instead.
func extendColumn[T comparable](previous, next []T) ([]T, bool) {
	if len(previous) == 0 {
		return slices.Clip(next), true
	}
	if len(next) < len(previous) || !slices.Equal(previous, next[:len(previous)]) {
		return slices.Clip(next), false
	}
	return append(previous, next[len(previous):]...), true
}

// shareMembershipLocked runs only for a private, committed view. It also
// derives the manifest additions when every previous partition is preserved.
func (state *collectionState) shareMembershipLocked(view *viewpb.DataViewOfCollection) (map[int64]int64, bool) {
	latest := latestView(state)
	if latest != nil && compareDataVersion(view.GetDataVersion(), latest.GetDataVersion()) <= 0 {
		// Recovery can install versions out of order.
		return nil, false
	}
	previous := state.membership.partitions
	extends := latest != nil && previous != nil && state.membership.version == latest.GetDataVersion()
	remaining := len(previous)
	partitionCount := 0
	for _, shard := range view.GetShards() {
		partitionCount += len(shard.GetPartitions())
	}
	next := make(map[segmentLocation]segmentColumns, partitionCount)
	var added map[int64]int64
	for _, shard := range view.GetShards() {
		for _, partition := range shard.GetPartitions() {
			key := segmentLocation{vchannel: shard.GetVchannel(), partitionID: partition.GetPartitionId()}
			old, found := previous[key]
			if found {
				remaining--
			}
			if _, duplicate := next[key]; duplicate {
				// Never use the same writable tail twice.
				state.membership = membershipWriter{}
				return nil, false
			}
			ids, keepIDs := extendColumn(old.ids, partition.SegmentIds)
			manifests, keepVersions := extendColumn(old.manifests, partition.SegmentManifestVersions)
			starts, _ := extendColumn(old.starts, partition.SegmentTransformStartAfterTimeticks)
			next[key] = segmentColumns{ids, manifests, starts}
			partition.SegmentIds = slices.Clip(ids)
			partition.SegmentManifestVersions = slices.Clip(manifests)
			partition.SegmentTransformStartAfterTimeticks = slices.Clip(starts)

			extends = extends && keepIDs && keepVersions && len(ids) == len(manifests) && len(old.ids) == len(old.manifests)
			if !extends || len(ids) == len(old.ids) {
				continue
			}
			if len(ids)-len(old.ids) > maxManifestChanges-len(added) {
				extends = false
				continue
			}
			if added == nil {
				added = make(map[int64]int64)
			}
			for i := len(old.ids); i < len(ids); i++ {
				added[ids[i]] = manifests[i]
			}
		}
	}
	state.membership = membershipWriter{version: view.GetDataVersion(), partitions: next}
	return added, extends && remaining == 0
}
