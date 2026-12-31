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
	"cmp"
	"context"
	"iter"
	"maps"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Writers serialize read-modify-write through Catalog per collection. Global
// readers only need the publication lock, which excludes Catalog I/O and retries.
// Published Infos and import receipts are immutable. Nested maps may be read
// with either the writer lock or a publication read lock for their collection.
type GlobalStatsMeta struct {
	writers      *lock.KeyLock[int64]
	publication  *lock.KeyLock[int64]
	byCollection typeutil.ConcurrentMap[int64, globalStatsFields]
	merged       typeutil.ConcurrentMap[model.GlobalStatsKey, typeutil.UniqueSet]
	imports      typeutil.ConcurrentMap[int64, model.ImportGlobalStats]
}

func newGlobalStatsMeta() *GlobalStatsMeta {
	return &GlobalStatsMeta{
		writers:     lock.NewKeyLock[int64](),
		publication: lock.NewKeyLock[int64](),
	}
}

// Calls touching several collections (e.g. a segment update pack) supply distinct IDs.
func lockGlobalCollections(locks *lock.KeyLock[int64], ids []int64) func() {
	if len(ids) == 1 {
		locks.Lock(ids[0])
		return func() { locks.Unlock(ids[0]) }
	}
	lock.LockManyOrdered(locks, ids)
	return func() { locks.UnlockMany(ids) }
}

func (g *GlobalStatsMeta) lockWriters(ids ...int64) func() {
	if g == nil || len(ids) == 0 {
		return func() {}
	}
	return lockGlobalCollections(g.writers, ids)
}

func (g *GlobalStatsMeta) lockPublication(ids ...int64) func() {
	if g == nil || len(ids) == 0 {
		return func() {}
	}
	return lockGlobalCollections(g.publication, ids)
}

func (g *GlobalStatsMeta) lockSnapshot(id int64) func() {
	if g == nil {
		return func() {}
	}
	g.publication.RLock(id)
	return func() { g.publication.RUnlock(id) }
}

func (g *GlobalStatsMeta) fields(id int64) globalStatsFields {
	fields, _ := g.byCollection.Get(id)
	return fields
}

func (g *GlobalStatsMeta) coverage(key model.GlobalStatsKey) typeutil.UniqueSet {
	ids, _ := g.merged.Get(key)
	return ids
}

func (g *GlobalStatsMeta) receipt(segmentID int64) model.ImportGlobalStats {
	fields, _ := g.imports.Get(segmentID)
	return fields
}

type globalStatsFields map[globalStatsField]globalStatsInstances

type globalStatsInstances map[int64]*model.GlobalStatsInfo

// The initial map may serve with legacy segments. A replacement takes over only at Complete.
func (instances globalStatsInstances) serving() *model.GlobalStatsInfo {
	var first, complete int64
	for id, info := range instances {
		if first == 0 || id < first {
			first = id
		}
		if info.CompleteVersion > 0 {
			complete = max(complete, id)
		}
	}
	return instances[max(first, complete)]
}

func (instances globalStatsInstances) maxID() int64 {
	var highest int64
	for id := range instances {
		highest = max(highest, id)
	}
	return highest
}

// A repeated reset supersedes any unfinished replacement. Retired IDs remain reserved until GC.
func (instances globalStatsInstances) active() globalStatsInstances {
	if len(instances) < 2 {
		return instances
	}
	current, latest := instances.serving(), instances.maxID()
	if len(instances) == 2 && current.Key.GlobalID != latest {
		return instances
	}
	return globalStatsInstances{current.Key.GlobalID: current, latest: instances[latest]}
}

type globalStatsField struct {
	vchannel string
	fieldID  int64
}

func (g *GlobalStatsMeta) fieldInstances(collectionID int64, vchannel string, fieldID int64) globalStatsInstances {
	if g == nil {
		return nil
	}
	return g.fields(collectionID)[globalStatsField{vchannel, fieldID}].active()
}

func (g *GlobalStatsMeta) get(key model.GlobalStatsKey) *model.GlobalStatsInfo {
	return g.fields(key.CollectionID)[globalStatsField{key.VChannel, key.FieldID}][key.GlobalID]
}

func (g *GlobalStatsMeta) put(info *model.GlobalStatsInfo) {
	key := info.Key
	fields := g.fields(key.CollectionID)
	if fields == nil {
		fields = make(globalStatsFields)
		g.byCollection.Insert(key.CollectionID, fields)
	}
	field := globalStatsField{key.VChannel, key.FieldID}
	if fields[field] == nil {
		fields[field] = make(map[int64]*model.GlobalStatsInfo)
	}
	fields[field][key.GlobalID] = info
}

func (g *GlobalStatsMeta) isMerged(info *model.GlobalStatsInfo, id int64) bool {
	return info.CompleteVersion > 0 || g.coverage(info.Key).Contain(id)
}

// Called during recovery or under the collection publication lock after persistence.
func (g *GlobalStatsMeta) publish(infos []*model.GlobalStatsInfo, actions []metastore.UpdateAction) {
	for _, action := range actions {
		if receipt, ok := action.Entry.(*metastore.ImportGlobalStatsEntry); ok {
			if action.Type == metastore.ActionDelete {
				g.imports.Remove(receipt.SegmentID)
			} else {
				g.imports.Insert(receipt.SegmentID, receipt.Deltas)
			}
			continue
		}
		entry, ok := action.Entry.(*metastore.GlobalStatsColumn)
		if !ok || !entry.IsMerged() {
			continue
		}
		if action.Type == metastore.ActionDelete {
			g.coverage(entry.Key).Remove(entry.OwnerID)
			continue
		}
		ids := g.coverage(entry.Key)
		if ids == nil {
			ids = typeutil.NewUniqueSet()
			g.merged.Insert(entry.Key, ids)
		}
		ids.Insert(entry.OwnerID)
	}
	for _, info := range infos {
		g.put(info)
	}
}

func (g *GlobalStatsMeta) all() iter.Seq[*model.GlobalStatsInfo] {
	return func(yield func(*model.GlobalStatsInfo) bool) {
		for _, id := range g.byCollection.Keys() {
			unlock := g.lockSnapshot(id)
			heads := slices.Collect(g.fields(id).all())
			unlock()
			for _, info := range heads {
				if !yield(info) {
					return
				}
			}
		}
	}
}

func (fields globalStatsFields) all() iter.Seq[*model.GlobalStatsInfo] {
	return func(yield func(*model.GlobalStatsInfo) bool) {
		for _, instances := range fields {
			for _, info := range instances.active() {
				if !yield(info) {
					return
				}
			}
		}
	}
}

// RecoverGlobalStats restores existing instances and import receipts after segments
// have been loaded. Call only during startup, before readers and writers start.
func (m *Meta) RecoverGlobalStats(ctx context.Context) error {
	stats, err := loadGlobalStats(ctx, m.Catalog)
	if err != nil {
		return err
	}
	m.globalStats = stats
	return m.reconcileGlobalStatsDroppedPartitions(ctx)
}

func loadGlobalStats(ctx context.Context, catalog metastore.GenericCatalog) (*GlobalStatsMeta, error) {
	versions, err := metastore.ListGlobalStats(ctx, catalog)
	if err != nil {
		return nil, merr.Wrap(err, "recover global stats")
	}
	stats := newGlobalStatsMeta()
	for _, version := range versions {
		if len(version.MergedSegments) != 0 {
			stats.merged.Insert(version.Key, version.MergedSegments)
		}
		current := *version
		current.MergedSegments = nil
		stats.put(&current)
	}
	// An uncommitted import can outlive the last Global of a dropped field.
	receipts, err := metastore.ListValues[*metastore.ImportGlobalStatsEntry](ctx, catalog, metastore.ImportGlobalStatsType, nil)
	if err != nil {
		return nil, merr.Wrap(err, "recover import stats receipts")
	}
	for _, receipt := range receipts {
		stats.imports.Insert(receipt.SegmentID, receipt.Deltas)
	}
	return stats, nil
}

// EnsureGlobalStats returns durable heads, including registered empty maps.
// Only registered formats may be advertised to writers.
func (m *Meta) EnsureGlobalStats(collectionID int64, vchannels []string, schema *schemapb.CollectionSchema) ([]*model.GlobalStatsInfo, error) {
	return m.initGlobalStats(collectionID, vchannels, schema, false)
}

// The gate controls first registration only. Persisted instances always recover.
func (m *Meta) initGlobalStats(collectionID int64, vchannels []string, schema *schemapb.CollectionSchema, recovering bool) ([]*model.GlobalStatsInfo, error) {
	fields, err := typeutil.BM25OutputFieldIDs(schema)
	// External refresh replaces segments without publishing Global contributions.
	if err != nil || len(fields) == 0 || typeutil.IsExternalCollection(schema) {
		return nil, err
	}
	if m == nil || m.globalStats == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("global stats metadata has not been recovered")
	}
	defer m.globalStats.lockWriters(collectionID)()
	var collection *CollectionInfo
	if m.MetaStore != nil {
		collection = m.GetCollection(collectionID)
	}
	// A config event can wake registration before the typed cache is evicted.
	enabled, _ := strconv.ParseBool(Params.DataCoordCfg.EnableGlobalStats.GetValue())
	// Truncate advances existing heads before publishing the new channel cutoff.
	truncating := collection != nil && IsCollectionTruncating(collection.Properties)
	var heads, created []*model.GlobalStatsInfo
	for _, channel := range vchannels {
		for _, field := range fields {
			if instances := m.globalStats.fieldInstances(collectionID, channel, field); len(instances) != 0 {
				heads = append(heads, instances.serving())
				continue
			}
			if !enabled || (recovering && truncating) {
				continue
			}
			if truncating {
				return nil, merr.WrapErrServiceNotReadyMsg("global stats registration is waiting for collection %d to finish truncating", collectionID)
			}
			key := model.GlobalStatsKey{CollectionID: collectionID, VChannel: channel, FieldID: field}
			info, err := m.globalStats.newInstance(key, model.GlobalStatsFormatMap)
			if err != nil {
				return nil, err
			}
			// A field added after truncate starts at the same fence as its channel's writers.
			if collection != nil {
				info.TruncateTT = collection.LastTruncateTimeTicks[channel]
			}
			created = append(created, info)
			heads = append(heads, info)
		}
	}
	if err := m.registerGlobalStatsLocked(m.Ctx, created); err != nil {
		return nil, err
	}
	return heads, nil
}

// Each field and channel can progress independently, but its initial cutoff belongs to the same write.
func (m *Meta) registerGlobalStatsLocked(ctx context.Context, created []*model.GlobalStatsInfo) error {
	for _, info := range created {
		info.LastCompactionTime = time.Now().Unix()
		actions := []metastore.UpdateAction{metastore.SaveGlobalStatsInfo(info)}
		if info.TruncateTT != 0 {
			actions = append(actions, metastore.SaveGlobalStatsTruncate(info.Key, info.TruncateTT))
		}
		if err := m.Catalog.UpdateAtomic(ctx, actions...); err != nil {
			return err
		}
		unlock := m.globalStats.lockPublication(info.Key.CollectionID)
		m.globalStats.put(info)
		unlock()
	}
	return nil
}

// All retained instances in this vchannel and field reserve their ID until GC.
func (g *GlobalStatsMeta) newInstance(key model.GlobalStatsKey, format string) (*model.GlobalStatsInfo, error) {
	highest := g.fields(key.CollectionID)[globalStatsField{key.VChannel, key.FieldID}].maxID()
	if highest == math.MaxInt64 {
		return nil, merr.WrapErrServiceInternalMsg("global stats IDs exhausted for collection %d vchannel %s field %d", key.CollectionID, key.VChannel, key.FieldID)
	}
	key.GlobalID = highest + 1
	return &model.GlobalStatsInfo{Key: key, Format: format}, nil
}

func (g *GlobalStatsMeta) prepare(update *model.GlobalStatsUpdate) ([]*model.GlobalStatsInfo, []metastore.UpdateAction, error) {
	var infos []*model.GlobalStatsInfo
	var actions []metastore.UpdateAction
	for start := 0; start < len(update.Deltas); {
		first := update.Deltas[start]
		end := start + 1
		for end < len(update.Deltas) && first.CompareType(update.Deltas[end]) == 0 {
			end++
		}
		deltas := update.Deltas[start:end]
		start = end
		instances := g.fieldInstances(update.CollectionID, update.VChannel, first.FieldID)
		matched := false
		for _, id := range slices.Sorted(maps.Keys(instances)) {
			current := instances[id]
			if current.Format != first.Format || len(first.TargetGlobalIDs) > 0 && !slices.Contains(first.TargetGlobalIDs, id) {
				continue
			}
			matched = true
			next, diffAction, err := appendGlobalStatsDiffs(current, update, deltas)
			if err != nil {
				return nil, nil, err
			}
			var coverage []metastore.UpdateAction
			for _, delta := range deltas {
				if current.CompleteVersion > 0 || slices.Contains(current.DroppedPartitions, delta.PartitionID) {
					continue
				}
				merged := delta.MergedSegments
				if update.Kind == model.GlobalStatsSegment {
					merged = update.OutputSegmentIDs
				}
				for _, segment := range merged {
					if !g.isMerged(current, segment) {
						coverage = append(coverage, metastore.SaveGlobalStatsMerged(current.Key, segment))
					}
				}
				for _, segment := range delta.RetiredSegments {
					if g.isMerged(current, segment) {
						coverage = append(coverage, metastore.DropGlobalStatsMerged(current.Key, segment))
					}
				}
			}
			if next == nil {
				if len(coverage) == 0 {
					continue
				}
				next = current.CloneForAppend()
			}
			if current.Version == math.MaxInt64 {
				return nil, nil, merr.WrapErrServiceInternalMsg("global stats version exhausted")
			}
			next.Version = current.Version + 1
			infos = append(infos, next)
			actions = append(actions, metastore.SaveGlobalStatsVersion(model.GlobalStatsRef{Key: next.Key, Version: next.Version}))
			// Recovery requires a version as soon as the first diff or coverage key exists.
			if diffAction.Entry != nil {
				actions = append(actions, diffAction)
			}
			actions = append(actions, coverage...)
		}
		if !matched {
			return nil, nil, merr.WrapErrDataIntegrityMsg("no compatible global stats instance for field %d in vchannel %s", first.FieldID, update.VChannel)
		}
	}
	return infos, actions, nil
}

// Canonical supplies one contribution per partition in ascending order for this definition.
func appendGlobalStatsDiffs(current *model.GlobalStatsInfo, update *model.GlobalStatsUpdate, deltas []model.GlobalStatsDelta) (*model.GlobalStatsInfo, metastore.UpdateAction, error) {
	var next *model.GlobalStatsInfo
	dmlTs := update.DmlTs
	var diffFiles map[int64][]int64
	for _, delta := range deltas {
		if len(delta.FileIDs) == 0 || slices.Contains(current.DroppedPartitions, delta.PartitionID) {
			continue
		}
		i := slices.IndexFunc(current.Partitions, func(p model.GlobalStatsPartition) bool { return p.PartitionID == delta.PartitionID })
		partition := model.GlobalStatsPartition{PartitionID: delta.PartitionID}
		if i >= 0 {
			partition = current.Partitions[i]
			if _, exists := partition.Diffs[update.Kind][update.OperationID]; exists {
				continue
			}
		}
		if next == nil {
			next = current.CloneForAppend()
			// An owner KV covers all its partitions with the same input timestamp.
			diffFiles = make(map[int64][]int64)
			for _, p := range current.Partitions {
				if old, ok := p.Diffs[update.Kind][update.OperationID]; ok {
					diffFiles[p.PartitionID] = old.FileIDs
					dmlTs = old.DmlTs
				}
			}
		}
		diffFiles[delta.PartitionID] = delta.FileIDs
		partition = partition.WithDiff(update.Kind, update.OperationID, model.GlobalStatsDiff{DmlTs: dmlTs, FileIDs: delta.FileIDs})
		// Only this partition can acquire a file already referenced by another owner.
		if err := partition.Validate(); err != nil {
			return nil, metastore.UpdateAction{}, err
		}
		if i < 0 {
			next.Partitions = append(next.Partitions, partition)
		} else {
			next.Partitions[i] = partition
		}
	}
	if next == nil {
		return nil, metastore.UpdateAction{}, nil
	}
	slices.SortFunc(next.Partitions, func(a, b model.GlobalStatsPartition) int { return cmp.Compare(a.PartitionID, b.PartitionID) })
	owner := metastore.GlobalStatsOwner{Key: next.Key, Type: update.Kind, OwnerID: update.OperationID}
	return next, metastore.SaveGlobalStatsDiff(owner, diffFiles, dmlTs), nil
}

// A pack can include unrelated edits. Lock the affected collections once,
// after replay has finished collecting segment writer locks.
func (m *Meta) globalStatsCollections(pack *UpdateSegmentPack) []int64 {
	if m.globalStats == nil {
		return nil
	}
	var ids []int64
	if pack.globalUpdate != nil {
		ids = append(ids, pack.globalUpdate.CollectionID)
	}
	tracked := len(ids) > 0 || len(pack.importReceipts) > 0
	for id, segment := range pack.Segments {
		if segment.GetState() == commonpb.SegmentState_Growing {
			continue
		}
		collection := segment.GetCollectionID()
		tracked = tracked || m.globalStats.byCollection.Contain(collection) || m.globalStats.imports.Contain(id)
		if !slices.Contains(ids, collection) {
			ids = append(ids, collection)
		}
	}
	if !tracked {
		return nil
	}
	return ids
}

// UpdateFlushGlobalStatsOperator captures an owned, canonical flush update for publication with the segment.
func UpdateFlushGlobalStatsOperator(update *model.GlobalStatsUpdate) (UpdateOperator, error) {
	if update == nil || update.Kind != model.GlobalStatsSegment {
		return nil, merr.WrapErrServiceInternalMsg("global stats flush operator requires a flush update")
	}
	flush, err := update.Canonical()
	if err != nil {
		return nil, err
	}
	return func(pack *UpdateSegmentPack) bool {
		pack.globalUpdate = flush
		return true
	}, nil
}

func (pack *UpdateSegmentPack) validateFlushGlobalStats() error {
	update := pack.globalUpdate
	segment := pack.Segments[update.OperationID]
	if segment == nil || segment.GetCollectionID() != update.CollectionID || segment.GetInsertChannel() != update.VChannel {
		return merr.WrapErrServiceInternalMsg("global stats flush segment %d has a different scope", update.OperationID)
	}
	for _, delta := range update.Deltas {
		if delta.PartitionID != segment.GetPartitionID() {
			return merr.WrapErrServiceInternalMsg("global stats flush delta has an unrelated partition")
		}
	}
	return nil
}

// prepareGlobalStats uses the same live partition list as the collection view.
// A late producer must not recreate a partition already removed by consolidation.
func (m *Meta) prepareGlobalStats(update *model.GlobalStatsUpdate) ([]*model.GlobalStatsInfo, []metastore.UpdateAction, error) {
	// Read the committed segment under the segment writer lock, before the flush's clone is published.
	var flush *SegmentInfo
	if update.Kind == model.GlobalStatsSegment {
		flush = m.Segments.GetSegment(update.OperationID)
		if segmentOwnerComplete(flush) {
			return nil, nil, nil
		}
	}
	if m.MetaStore != nil {
		collection := m.GetCollection(update.CollectionID)
		// A replica shard can flush before the cross-channel CREATE callback publishes its scope.
		if flush != nil && collection == nil {
			return nil, nil, merr.WrapErrServiceNotReadyMsg("BM25 flush is waiting for collection %d", update.CollectionID)
		}
		if !collection.IsCreated() {
			return nil, nil, nil
		}
		filtered := *update
		filtered.Deltas = make([]model.GlobalStatsDelta, 0, len(update.Deltas))
		for _, delta := range update.Deltas {
			if !slices.Contains(collection.Partitions, delta.PartitionID) {
				if flush != nil && !slices.Contains(collection.DroppingPartitions, delta.PartitionID) {
					return nil, nil, merr.WrapErrServiceNotReadyMsg("BM25 flush is waiting for partition %d", delta.PartitionID)
				}
				continue
			}
			filtered.Deltas = append(filtered.Deltas, delta)
		}
		update = &filtered
	}
	return m.globalStats.prepare(update)
}
