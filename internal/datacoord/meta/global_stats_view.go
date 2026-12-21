package meta

import (
	"maps"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Caller holds the collection writer or publication read lock. Overrides are unpublished after-images from the same
// transaction, so flush cannot pair its new segment with the previous head.
func (m *Meta) globalStatsSnapshotLocked(collectionID int64, segments func() []*SegmentInfo, overrides []*model.GlobalStatsInfo, actions []metastore.UpdateAction) []*viewpb.GlobalStatsInfo {
	if m.globalStats == nil {
		return nil
	}
	infos := make(map[model.GlobalStatsKey]*model.GlobalStatsInfo)
	for _, instances := range m.globalStats.fields(collectionID) {
		info := instances.serving()
		infos[info.Key] = info
	}
	for _, info := range overrides {
		if _, ok := infos[info.Key]; ok {
			infos[info.Key] = info
		}
	}
	if len(infos) == 0 {
		return nil
	}
	// DROP FUNCTION retires its output fields. Only older Views should pin their legacy segments.
	// Keep a pending ADD as well, and retain pins until schema recovery is ready.
	var partitions typeutil.Set[int64]
	if m.MetaStore != nil {
		coll := m.GetCollection(collectionID)
		if coll.IsCreated() {
			partitions = typeutil.NewSet(coll.Partitions...)
		}
		if schema, err := m.globalStatsSchema(m.Ctx, coll); err == nil && schema != nil {
			for key := range infos {
				if typeutil.GetField(schema, key.FieldID) == nil {
					delete(infos, key)
				}
			}
		}
	}
	result := make([]*viewpb.GlobalStatsInfo, 0, len(infos))
	for key, info := range infos {
		if info.CompleteVersion > 0 {
			result = append(result, info.IntoProto())
			delete(infos, key)
		}
	}
	if len(infos) == 0 {
		return result
	}
	// Use logical leaves before index readiness substitutes physical ancestors.
	byChannel := make(map[string][]*SegmentInfo)
	for _, s := range segments() {
		if globalSealed(s) && s.GetNumOfRows() > 0 && (partitions == nil || partitions.Contain(s.GetPartitionID())) {
			channel := s.GetInsertChannel()
			byChannel[channel] = append(byChannel[channel], s)
		}
	}

	for key, info := range infos {
		// Flush and group publication bind the View before the shared index is updated.
		var pending map[int64]bool
		for _, action := range actions {
			if entry, ok := action.Entry.(*metastore.GlobalStatsColumn); ok && entry.IsMerged() && entry.Key == key {
				if pending == nil {
					pending = make(map[int64]bool)
				}
				pending[entry.OwnerID] = action.Type != metastore.ActionDelete
			}
		}
		load := info.IntoProto()
		lacks := make(map[int64][]int64)
		for _, s := range byChannel[key.VChannel] {
			id := s.GetID()
			merged, ok := pending[id]
			if !ok {
				merged = m.globalStats.isMerged(info, id)
			}
			if merged || info.TruncateTT != 0 && SegmentEffectiveDmlTs(s.SegmentInfo) <= info.TruncateTT {
				continue
			}
			if info.Format != model.GlobalStatsFormatMap || s.GetState() == commonpb.SegmentState_Flushing {
				load.HasUnresolvedSegments = true
				lacks = nil
				break
			}
			lacks[s.GetPartitionID()] = append(lacks[s.GetPartitionID()], id)
		}
		for _, pid := range slices.Sorted(maps.Keys(lacks)) {
			ids := lacks[pid]
			slices.Sort(ids)
			load.LegacyPartitions = append(load.LegacyPartitions, &viewpb.GlobalStatsLegacyPartition{PartitionId: pid, SegmentIds: ids})
		}
		result = append(result, load)
	}
	return result
}

// Only incomplete serving heads need the post-commit segment list.
func (m *Meta) bindGlobalStatsLocked(view *viewpb.DataViewOfCollection, project func(int64) []*SegmentInfo, heads []*model.GlobalStatsInfo, changes map[int64]*SegmentInfo, actions []metastore.UpdateAction) {
	id := view.GetCollectionId()
	segments := func() []*SegmentInfo {
		current := slices.DeleteFunc(project(id), func(s *SegmentInfo) bool {
			return changes[s.GetID()] != nil
		})
		for _, s := range changes {
			if s.GetCollectionID() == id {
				current = append(current, s)
			}
		}
		return current
	}
	dataview.BindGlobalStats(view, m.globalStatsSnapshotLocked(id, segments, heads, actions))
}
