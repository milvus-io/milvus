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

package meta

import (
	"context"
	"math"
	"slices"
	"time"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// PublishedGlobalStatsCompaction recovers the worker output from the single info KV.
// The task owns its file ID range exclusively, even if the worker has since exited.
func (m *Meta) PublishedGlobalStatsCompaction(task *datapb.CompactionTask) *datapb.CompactionPlanResult {
	plan := task.GetGlobalStatsCompaction()
	key := model.GlobalStatsKey{CollectionID: task.GetCollectionID(), VChannel: task.GetChannel(), FieldID: plan.GetFieldId(), GlobalID: plan.GetGlobalId()}
	unlock := m.globalStats.lockSnapshot(key.CollectionID)
	current := m.globalStats.get(key)
	unlock()
	ids := plan.GetPreAllocatedFileIds()
	if current == nil || current.Main < ids.GetBegin() || current.Main >= ids.GetEnd() {
		return nil
	}
	output := &datapb.GlobalStatsCompactionResult{Main: current.Main, TruncateTt: plan.GetTruncateTt(), PartitionMains: make(map[int64]int64)}
	// Concurrent appends can add partitions, but only this task can install mains.
	for _, p := range current.Partitions {
		if p.Main != 0 {
			output.PartitionMains[p.PartitionID] = p.Main
		}
	}
	return &datapb.CompactionPlanResult{PlanID: task.GetPlanID(), State: datapb.CompactionTaskState_completed, GlobalStatsCompaction: output}
}

// ApplyGlobalStatsCompaction adopts the validated update from GlobalStatsCompactionResultFromProto.
// The collection writer orders it with append-only flush and segment-compaction publications.
func (m *Meta) ApplyGlobalStatsCompaction(ctx context.Context, update *model.GlobalStatsCompactionUpdate) (model.GlobalStatsRef, bool, error) {
	var empty model.GlobalStatsRef
	changed := false
	defer func() {
		if changed {
			m.RecomputeDataView(m.Ctx, update.Key.CollectionID)
		}
	}()
	defer m.globalStats.lockWriters(update.Key.CollectionID)()
	if err := ctx.Err(); err != nil {
		return empty, false, err
	}
	if m.globalStats == nil || m.Ctx == nil {
		return empty, false, merr.WrapErrServiceNotReadyMsg("global stats metadata has not been recovered")
	}
	if err := m.Ctx.Err(); err != nil {
		return empty, false, err
	}
	current := m.globalStats.get(update.Key)
	if current != nil && current.Main != update.InputMain && current.Main != update.OutputMain {
		// A later consolidation owns this baseline.
		return model.GlobalStatsRef{Key: current.Key, Version: current.Version}, false, nil
	}
	if m.MetaStore != nil {
		collection := m.GetCollection(update.Key.CollectionID)
		if !collection.IsCreated() {
			return empty, false, merr.WrapErrDataIntegrityMsg("global stats compaction scope was dropped")
		}
	}
	if current == nil {
		return empty, false, merr.WrapErrDataIntegrityMsg("global stats compaction instance no longer exists")
	}
	next, actions, err := prepareGlobalStatsCompaction(current, update)
	if err != nil {
		return empty, false, err
	}
	ref := model.GlobalStatsRef{Key: next.Key, Version: next.Version}
	if len(actions) == 0 {
		return ref, false, nil
	}
	if err := ctx.Err(); err != nil {
		return empty, false, err
	}
	if err := m.Catalog.Update(ctx, actions...); err != nil {
		return empty, false, err
	}
	defer m.globalStats.lockPublication(update.Key.CollectionID)()
	m.globalStats.put(next)
	changed = true
	return ref, true, nil
}

// The channel main, partition mains and their DML timestamp share one info KV.
// Check the captured inputs only when installing the worker's output.
func installGlobalStatsMains(next *model.GlobalStatsInfo, update *model.GlobalStatsCompactionUpdate, partitionIndex map[int64]int) error {
	if next.MainDmlTs != update.MainDmlTs {
		return merr.WrapErrDataIntegrityMsg("global stats compaction input main DML timestamp changed")
	}
	if !typeutil.NewSet(next.DroppedPartitions...).Contain(update.InputDroppedPartitions...) {
		return merr.WrapErrDataIntegrityMsg("global stats compaction drop disappeared")
	}
	// Preserve the task snapshot even if a later truncate has already advanced the head.
	if !model.GlobalStatsAfterTruncate(next.MainDmlTs, update.TruncateTT) {
		next.MainDmlTs = 0
	}
	for _, input := range update.Partitions {
		i, ok := partitionIndex[input.PartitionID]
		if !ok {
			return merr.WrapErrDataIntegrityMsg("global stats compaction partition disappeared")
		}
		if next.Partitions[i].Main != input.InputMain {
			return merr.WrapErrDataIntegrityMsg("global stats compaction partition main changed")
		}
		next.Partitions[i].Main = input.OutputMain
		if input.OutputMain == 0 {
			continue
		}
		for _, diff := range input.InputDiffs {
			if model.GlobalStatsAfterTruncate(diff.DmlTs, update.TruncateTT) {
				next.MainDmlTs = max(next.MainDmlTs, diff.DmlTs)
			}
		}
	}
	next.Main = update.OutputMain
	next.LastCompactionTime = time.Now().Unix()
	return nil
}

func prepareGlobalStatsCompaction(current *model.GlobalStatsInfo, update *model.GlobalStatsCompactionUpdate) (*model.GlobalStatsInfo, []metastore.UpdateAction, error) {
	next := current.CloneForAppend()
	partitionIndex := make(map[int64]int, len(next.Partitions))
	for i, p := range next.Partitions {
		partitionIndex[p.PartitionID] = i
	}
	// The info write can survive a restart before all owner KVs are retired.
	resuming := current.Main == update.OutputMain
	if !resuming {
		if err := installGlobalStatsMains(next, update, partitionIndex); err != nil {
			return nil, nil, err
		}
	}
	owners := make(map[metastore.GlobalStatsOwner]map[int64][]int64)
	ownerDmlTs := make(map[metastore.GlobalStatsOwner]uint64)
	for _, input := range update.Partitions {
		i, ok := partitionIndex[input.PartitionID]
		if !ok {
			continue // Already removed by an earlier batch of the same task.
		}
		partition := &next.Partitions[i]
		selected := make(map[int64]bool, len(input.InputDiffs))
		for _, diff := range input.InputDiffs {
			for _, id := range diff.FileIDs {
				selected[id] = true
			}
		}
		var remaining model.GlobalStatsDiffs
		for kind, bucket := range partition.Diffs {
			for ownerID, diff := range bucket {
				count := 0
				for _, fileID := range diff.FileIDs {
					if selected[fileID] {
						count++
					}
				}
				if count == 0 {
					remaining.Add(kind, ownerID, diff)
					continue
				}
				if count != len(diff.FileIDs) {
					return nil, nil, merr.WrapErrDataIntegrityMsg("global stats compaction splits an owner contribution")
				}
				for _, fileID := range diff.FileIDs {
					delete(selected, fileID)
				}
				owners[metastore.GlobalStatsOwner{Key: next.Key, Type: kind, OwnerID: ownerID}] = nil
			}
		}
		if !resuming && len(selected) != 0 {
			return nil, nil, merr.WrapErrDataIntegrityMsg("global stats compaction input disappeared")
		}
		partition.Diffs = remaining
	}
	if resuming && len(owners) == 0 {
		return current, nil, nil
	}
	// A newly dropped partition keeps its updated main so the retained marker
	// subtracts exactly what this task incorporated into the channel baseline.
	next.Partitions = slices.DeleteFunc(next.Partitions, func(p model.GlobalStatsPartition) bool {
		if p.Main != 0 || len(p.Diffs) != 0 {
			return false
		}
		delete(partitionIndex, p.PartitionID)
		return true
	})
	next.DroppedPartitions = slices.DeleteFunc(slices.Clone(next.DroppedPartitions), func(id int64) bool {
		_, retained := partitionIndex[id]
		return !retained
	})
	// Only affected owner KVs need rebuilding if another partition still uses them.
	for _, p := range next.Partitions {
		for kind, bucket := range p.Diffs {
			for id, diff := range bucket {
				owner := metastore.GlobalStatsOwner{Key: next.Key, Type: kind, OwnerID: id}
				retained, changed := owners[owner]
				if !changed {
					continue
				}
				if retained == nil {
					retained = make(map[int64][]int64)
					owners[owner] = retained
				}
				retained[p.PartitionID] = diff.FileIDs
				ownerDmlTs[owner] = diff.DmlTs
			}
		}
	}
	if next.Version == math.MaxInt64 {
		return nil, nil, merr.WrapErrServiceInternalMsg("global stats version exhausted")
	}
	next.Version++
	// The first write identifies the result. Commit the version and dropped partitions before
	// removing owners so a replay with no remaining owners can return immediately.
	actions := make([]metastore.UpdateAction, 0, 3+len(owners))
	if !resuming {
		actions = append(actions, metastore.SaveGlobalStatsInfo(next))
	}
	actions = append(actions, metastore.SaveGlobalStatsVersion(model.GlobalStatsRef{Key: next.Key, Version: next.Version}),
		metastore.SaveGlobalStatsDroppedPartitions(next.Key, next.DroppedPartitions))
	for owner, partitions := range owners {
		if partitions == nil {
			actions = append(actions, metastore.DropGlobalStatsDiff(owner))
		} else {
			actions = append(actions, metastore.SaveGlobalStatsDiff(owner, partitions, ownerDmlTs[owner]))
		}
	}
	return next, actions, next.Validate()
}

// GlobalStatsCompactionCandidates borrows immutable Infos; callers must not modify them.
// The selector checks owner eligibility and trigger thresholds.
func (m *Meta) GlobalStatsCompactionCandidates() []*model.GlobalStatsInfo {
	var candidates []*model.GlobalStatsInfo
	if m.globalStats == nil {
		return nil
	}
	for info := range m.globalStats.all() {
		if len(info.DroppedPartitions) == 0 && !slices.ContainsFunc(info.Partitions, func(p model.GlobalStatsPartition) bool { return len(p.Diffs) != 0 }) {
			continue
		}
		collection := m.GetCollection(info.Key.CollectionID)
		if collection.IsCreated() && !HasPendingTruncate(info.Key.CollectionID) && !IsCollectionTruncating(collection.Properties) {
			candidates = append(candidates, info)
		}
	}
	return candidates
}

// IsCurrentGlobalStatsMain allows appends. Truncate can advance the cutoff
// without changing the main while a candidate is being selected.
func (m *Meta) IsCurrentGlobalStatsMain(info *model.GlobalStatsInfo) bool {
	defer m.globalStats.lockSnapshot(info.Key.CollectionID)()
	current := m.globalStats.get(info.Key)
	return current != nil && current.Main == info.Main && current.TruncateTT == info.TruncateTT
}
