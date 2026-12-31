package dataview

import (
	"cmp"
	"context"
	"slices"

	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// FlushBindsGlobalStats uses the captured View and request. A first registration
// racing a plain flush publishes its own View and cannot mutate the shared base.
func FlushBindsGlobalStats(view *viewpb.DataViewOfCollection, hasDelta bool) bool {
	return hasDelta || len(view.GetGlobalStatsLoadInfo()) > 0
}

// projectResources retains the legacy projector contract for users without
// Global stats; production captures membership and heads in one metadata read.
func (m *dataViewManager) projectResources(ctx context.Context, collectionID int64, previous *viewpb.DataViewOfCollection, project Projector) ([]LoadableSegment, []*viewpb.GlobalStatsInfo, error) {
	if m.globalStatsProjector != nil {
		return m.globalStatsProjector(ctx, collectionID, previous)
	}
	segments, err := project(ctx, collectionID, previous)
	return segments, nil, err
}

// HasGlobalStats checks registration without copying segment lists. Normal
// DataView updates advance the versions of already registered instances.
func (m *dataViewManager) HasGlobalStats(collectionID int64, heads []*model.GlobalStatsInfo) bool {
	state := m.getState(collectionID)
	if state == nil {
		return false
	}
	state.mu.Lock()
	infos := latestView(state).GetGlobalStatsLoadInfo()
	state.mu.Unlock()
	registered := make(map[model.GlobalStatsKey]struct{}, len(infos))
	for _, info := range infos {
		registered[model.GlobalStatsRefFromProto(info.GetRef()).Key] = struct{}{}
	}
	for _, head := range heads {
		if _, ok := registered[head.Key]; !ok {
			return false
		}
	}
	return true
}

// Meta selects one serving generation per field. Preserve registration even
// when coverage is insufficient to expose a load reference.
func BindGlobalStats(view *viewpb.DataViewOfCollection, infos []*viewpb.GlobalStatsInfo) {
	view.GlobalStatsLoadInfo = slices.Clone(infos)
	slices.SortFunc(view.GlobalStatsLoadInfo, func(a, b *viewpb.GlobalStatsInfo) int {
		x, y := a.GetRef(), b.GetRef()
		return cmp.Or(cmp.Compare(x.GetVchannel(), y.GetVchannel()), cmp.Compare(x.GetField().GetFieldId(), y.GetField().GetFieldId()))
	})
	byChannel := make(map[string][]*viewpb.FieldGlobalStatsRef)
	for i, info := range view.GlobalStatsLoadInfo {
		ref := info.GetRef()
		if model.GlobalStatsCanServe(info) {
			channel := ref.GetVchannel()
			byChannel[channel] = append(byChannel[channel], ref.GetField())
			continue
		}
		view.GlobalStatsLoadInfo[i] = &viewpb.GlobalStatsInfo{
			Ref: ref, Format: info.GetFormat(), HasUnresolvedSegments: info.GetHasUnresolvedSegments(),
		}
	}
	for _, shard := range view.GetShards() {
		shard.GlobalStats = byChannel[shard.GetVchannel()]
	}
}
