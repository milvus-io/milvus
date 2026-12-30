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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// GlobalStatsFileIDs tracks immutable log IDs. Diffs can be shared across generations.
// Snapshot unpublished receipts before reading the heads into which they can move.
func (m *Meta) GlobalStatsFileIDs() map[int64]struct{} {
	ids := make(map[int64]struct{})
	add := func(files []int64) {
		for _, id := range files {
			ids[id] = struct{}{}
		}
	}
	var staged []*model.SegmentChangeGroup
	m.groupMu.RLock()
	for _, group := range m.segmentChangeGroups {
		if !group.IsTerminal() && len(group.GlobalStats) > 0 {
			staged = append(staged, group)
		}
	}
	m.groupMu.RUnlock()
	for _, group := range staged {
		for _, d := range group.GlobalStats {
			add(d.GetFileIds())
		}
	}
	m.globalStats.imports.Range(func(_ int64, fields model.ImportGlobalStats) bool {
		for _, formats := range fields {
			for _, files := range formats {
				add(files)
			}
		}
		return true
	})
	var heads []*model.GlobalStatsInfo
	for _, id := range m.globalStats.byCollection.Keys() {
		unlock := m.globalStats.lockSnapshot(id)
		fields := m.globalStats.fields(id)
		for _, instances := range fields {
			for _, info := range instances {
				heads = append(heads, info)
			}
		}
		unlock()
	}
	for _, info := range heads {
		ids[info.Main] = struct{}{}
		for _, p := range info.Partitions {
			ids[p.Main] = struct{}{}
			for _, owners := range p.Diffs {
				for _, diff := range owners {
					add(diff.FileIDs)
				}
			}
		}
	}
	for _, view := range m.DataViewManager.ReferencedGlobalStats() {
		ids[view.GetMain()] = struct{}{}
		for _, p := range view.GetPartitions() {
			ids[p.GetMain()] = struct{}{}
			for _, diff := range p.GetDiffs() {
				add(diff.GetFileIds())
			}
		}
	}
	return ids
}

// Retired instances still reserve their IDs until their private files and keys are gone.
func (m *Meta) retiredGlobalStatsLocked(ctx context.Context, key model.GlobalStatsKey) bool {
	c := m.GetCollection(key.CollectionID)
	if c == nil {
		// CREATE and RESTORE register the head before publishing the collection.
		return !broadcast.HasPendingBroadcast(key.CollectionID, message.MessageTypeCreateCollection, message.MessageTypeRestoreSnapshot) &&
			m.GcConfirm(ctx, key.CollectionID, common.AllPartitionsID)
	}
	if !c.IsCreated() {
		return false
	}
	instances := m.globalStats.fields(key.CollectionID)[globalStatsField{key.VChannel, key.FieldID}]
	if instances.active()[key.GlobalID] == nil {
		return true
	}
	// Pending ADD can register its target before the published schema changes.
	if typeutil.GetField(c.Schema, key.FieldID) != nil {
		return false
	}
	schema, err := m.globalStatsSchema(ctx, c)
	return err == nil && schema != nil && typeutil.GetField(schema, key.FieldID) == nil
}

func (m *Meta) RetiredGlobalStats(ctx context.Context) []model.GlobalStatsKey {
	var retired []model.GlobalStatsKey
	for _, id := range m.globalStats.byCollection.Keys() {
		unlock := m.globalStats.lockSnapshot(id)
		fields := m.globalStats.fields(id)
		for _, instances := range fields {
			for _, info := range instances {
				if m.retiredGlobalStatsLocked(ctx, info.Key) {
					retired = append(retired, info.Key)
				}
			}
		}
		unlock()
	}
	return retired
}

func (m *Meta) DropGlobalStatsInstance(ctx context.Context, key model.GlobalStatsKey) error {
	defer m.globalStats.lockWriters(key.CollectionID)()
	if m.globalStats.get(key) == nil || !m.retiredGlobalStatsLocked(ctx, key) {
		return nil
	}
	if err := m.Catalog.Update(ctx, metastore.DropGlobalStatsInstance(key)); err != nil {
		return err
	}
	defer m.globalStats.lockPublication(key.CollectionID)()
	m.globalStats.merged.Remove(key)
	fields := m.globalStats.fields(key.CollectionID)
	field := globalStatsField{key.VChannel, key.FieldID}
	delete(fields[field], key.GlobalID)
	if len(fields[field]) == 0 {
		delete(fields, field)
	}
	if len(fields) == 0 {
		m.globalStats.byCollection.Remove(key.CollectionID)
	}
	return nil
}

// Completed generations never write merged markers again, and dropped segment IDs
// cannot be reused. Their deletes can span many transactions without blocking writers.
func (m *Meta) GCGlobalStatsCoverage(ctx context.Context, paused func(int64) bool) error {
	g := m.globalStats
	limit := Params.MetaStoreCfg.MaxEtcdTxnNum.GetAsInt()
	var batch []metastore.UpdateAction
	flush := func(collectionID int64) error {
		if len(batch) == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !paused(collectionID) {
			if err := m.Catalog.Update(ctx, batch...); err != nil {
				return err
			}
			defer g.lockPublication(collectionID)()
			g.publish(nil, batch)
		}
		batch = batch[:0]
		return nil
	}

	for key, ids := range g.merged.Range {
		unlock := g.lockSnapshot(key.CollectionID)
		info := g.get(key)
		unlock()
		if info == nil || info.CompleteVersion == 0 {
			continue
		}
		for id := range ids {
			batch = append(batch, metastore.DropGlobalStatsMerged(key, id))
			if len(batch) >= limit {
				if err := flush(key.CollectionID); err != nil {
					return err
				}
			}
		}
		if err := flush(key.CollectionID); err != nil {
			return err
		}
		if len(ids) == 0 {
			g.merged.Remove(key)
		}
	}

	// Receipts are keyed by segment. A single transaction can cover several collections.
	var ids []int64
	for id := range g.imports.Range {
		ids = append(ids, id)
		if len(ids) >= limit {
			if err := m.gcImportReceipts(ctx, ids, paused); err != nil {
				return err
			}
			ids = ids[:0]
		}
	}
	return m.gcImportReceipts(ctx, ids, paused)
}

func (m *Meta) gcImportReceipts(ctx context.Context, ids []int64, paused func(int64) bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var batch []metastore.UpdateAction
	locks := m.GetSegmentLocks()
	for _, id := range ids {
		var owner int64 // Only a global pause applies once the segment is gone.
		if s := m.Segments.GetSegment(id); s != nil {
			if s.GetState() != commonpb.SegmentState_Dropped {
				continue
			}
			owner = s.GetCollectionID()
		} else {
			// A private sort can replay into this ID. Keep it absent through receipt deletion.
			if !locks.TryRLock(id) {
				continue
			}
			defer locks.RUnlock(id)
			if m.Segments.GetSegment(id) != nil {
				continue
			}
		}
		if !paused(owner) {
			batch = append(batch, metastore.UpdateImportGlobalStats(id, nil))
		}
	}
	if len(batch) == 0 {
		return nil
	}
	if err := m.Catalog.Update(ctx, batch...); err != nil {
		return err
	}
	m.globalStats.publish(nil, batch)
	return nil
}
