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

package dataview

import (
	"context"
	"sort"
	"strconv"
	"sync"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// isStandbySplitShard reports whether shard is a pre-cutover standby target
// shadowing its source shard (SplitSource present, SwitchTimeTick == 0).
func isStandbySplitShard(shard *viewpb.DataViewOfShard) bool {
	return shard.GetSplitSource() != nil && shard.GetSplitSource().GetSwitchTimetick() == 0
}

// BeginSplitViewUpdate serializes split DataView transitions (prewarm, cutover,
// drain completion) with Flush, compaction, and reconciliation. The caller
// persists the new DataView while holding the per-collection lock, then
// invokes commit() before releasing it, or quarantine() if an ambiguous
// catalog error leaves the persisted outcome uncertain.
func (m *dataViewManager) BeginSplitViewUpdate(ctx context.Context, collectionID int64) (base, next *viewpb.DataViewOfCollection, commit func() error, abort func(), quarantine func(), err error) {
	state, unlock := m.lockStateForMutation(collectionID)
	if state == nil {
		return nil, nil, nil, nil, nil, merr.WrapErrServiceNotReadyMsg("collection %d DataView was dropped", collectionID)
	}
	if err := m.syncQuarantinedStateLocked(ctx, state); err != nil {
		unlock()
		return nil, nil, nil, nil, nil, err
	}
	base = latestView(state)
	if base == nil {
		unlock()
		return nil, nil, nil, nil, nil, merr.WrapErrServiceNotReadyMsg("collection %d has no published DataView", collectionID)
	}
	next = canonicalDataViewClone(base)
	next.DataVersion = nextDataVersion(base, dataViewAdvanceCompact)
	var once sync.Once
	var result error
	commit = func() error {
		once.Do(func() {
			defer unlock()
			result = m.persistMemoryLockedWithStats(state, next, state.latest.stats)
			state.changed.NotifyAll()
		})
		return result
	}
	abort = func() { once.Do(unlock) }
	quarantine = func() {
		once.Do(func() {
			state.needCatalogSync = true
			unlock()
		})
	}
	return base, next, commit, abort, quarantine, nil
}

// syncQuarantinedStateLocked reconciles in-memory DataViews from the catalog
// after an ambiguous split persistence failure before allowing subsequent
// mutations or latest-view reads to observe a potentially stale snapshot.
func (m *dataViewManager) syncQuarantinedStateLocked(ctx context.Context, state *collectionState) error {
	if !state.needCatalogSync {
		return nil
	}
	if m.catalog == nil {
		state.needCatalogSync = false
		return nil
	}
	views, err := metastore.ListValues[*viewpb.DataViewOfCollection](ctx, m.catalog, metastore.DataViewType, []string{strconv.FormatInt(state.id, 10)})
	if err != nil {
		return err
	}
	var stats map[int64]SegmentStats
	if state.latest != nil {
		stats = state.latest.stats
	}
	sort.Slice(views, func(i, j int) bool {
		return compareDataVersion(views[i].GetDataVersion(), views[j].GetDataVersion()) < 0
	})
	for _, v := range views {
		key := protoVersionToStruct(v.GetDataVersion())
		if state.versions[key] != nil {
			continue
		}
		if err := m.persistMemoryLockedWithStats(state, v, stats); err != nil {
			return err
		}
	}
	if len(views) > 0 {
		highest := protoVersionToStruct(views[len(views)-1].GetDataVersion())
		if entry := state.versions[highest]; entry != nil && (state.latest == nil || compareDataVersion(entry.view.GetDataVersion(), state.latest.view.GetDataVersion()) > 0) {
			state.latest = entry
			m.publishDataViewLocked(state)
			state.changed.NotifyAll()
		}
	}
	state.needCatalogSync = false
	return nil
}

// remapDrainingSplitFlush routes tail segments flushed on a switched-out source
// shard directly into their active target shard (whose SplitSource references
// that parent), and advances the target shards' SplitSource.GrowingStartAfterTimetick
// watermark (capped at SwitchTimeTick) when source WAL progress is reported.
func remapDrainingSplitFlush(view *viewpb.DataViewOfCollection, event FlushDataViewEvent) ([]LoadableSegment, map[string]uint64) {
	shardsByVC := make(map[string]*viewpb.DataViewOfShard, len(view.GetShards()))
	drainingTargets := make(map[string][]*viewpb.DataViewOfShard)
	for _, sh := range view.GetShards() {
		shardsByVC[sh.GetVchannel()] = sh
		if ss := sh.GetSplitSource(); ss != nil && ss.GetSwitchTimetick() > 0 && ss.GetParentVchannel() != "" {
			drainingTargets[ss.GetParentVchannel()] = append(drainingTargets[ss.GetParentVchannel()], sh)
		}
	}
	if len(drainingTargets) == 0 {
		return event.Segments, event.GrowingTransformStarts
	}
	segments := make([]LoadableSegment, len(event.Segments))
	copy(segments, event.Segments)
	for i := range segments {
		src := segments[i].VChannel
		dst := segments[i].SplitTargetVchannel
		if dst == "" || shardsByVC[src] != nil {
			continue
		}
		if targetShard := shardsByVC[dst]; targetShard != nil && targetShard.GetSplitSource().GetParentVchannel() == src {
			segments[i].VChannel = dst
		}
	}
	starts := event.GrowingTransformStarts
	for src, tick := range event.GrowingTransformStarts {
		if shardsByVC[src] != nil || len(drainingTargets[src]) == 0 {
			continue
		}
		for _, targetShard := range drainingTargets[src] {
			ss := targetShard.GetSplitSource()
			capped := min(tick, ss.GetSwitchTimetick())
			if capped > ss.GetGrowingStartAfterTimetick() {
				ss.GrowingStartAfterTimetick = capped
			}
		}
		if starts != nil {
			cloned := make(map[string]uint64, len(starts))
			for k, v := range starts {
				if k != src {
					cloned[k] = v
				}
			}
			starts = cloned
		}
	}
	return segments, starts
}
