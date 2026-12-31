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
	"maps"
	"slices"

	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ResetBM25Stats registers an empty replacement. Both generations consume the same map diffs.
func (m *Meta) ResetBM25Stats(ctx context.Context, collectionID int64) error {
	defer m.globalStats.lockWriters(collectionID)()
	c := m.GetCollection(collectionID)
	if !c.IsCreated() {
		return merr.WrapErrCollectionNotFound(collectionID)
	}
	if c.IsExternal() {
		return merr.WrapErrOperationNotSupportedMsg("BM25 Global Stats reset is unavailable for external collections")
	}
	fields, err := typeutil.BM25OutputFieldIDs(c.Schema)
	if err != nil {
		return err
	}
	if len(fields) == 0 {
		return merr.WrapErrParameterInvalidMsg("collection %d has no BM25 output fields", collectionID)
	}
	if HasPendingTruncate(collectionID) || IsCollectionTruncating(c.Properties) {
		return merr.WrapErrServiceNotReadyMsg("BM25 reset is waiting for truncate of collection %d", collectionID)
	}
	var created []*model.GlobalStatsInfo
	for _, channel := range c.VChannelNames {
		for _, field := range fields {
			current := m.globalStats.fieldInstances(collectionID, channel, field).serving()
			if current == nil {
				return merr.WrapErrServiceNotReadyMsg("BM25 global stats are not registered for %s field %d", channel, field)
			}
			next, err := m.globalStats.newInstance(current.Key, current.Format)
			if err != nil {
				return err
			}
			next.TruncateTT = current.TruncateTT
			created = append(created, next)
		}
	}
	return m.registerGlobalStatsLocked(ctx, created)
}

// Only uncompleted generations need WAL and segment coverage checks.
func (m *Meta) pendingGlobalStats() map[string][]model.GlobalStatsKey {
	if m.globalStats == nil {
		return nil
	}
	pending := make(map[string][]model.GlobalStatsKey)
	for info := range m.globalStats.all() {
		if info.CompleteVersion == 0 && info.Format == model.GlobalStatsFormatMap {
			key := info.Key
			pending[key.VChannel] = append(pending[key.VChannel], key)
		}
	}
	return pending
}

// GlobalStatsBackfillCandidates checks the writer boundary outside the publication lock.
// A zero task budget still checks whether pending instances can become Complete.
func (m *Meta) GlobalStatsBackfillCandidates(ctx context.Context, limit int) []*SegmentInfo {
	if m.StreamingNodeCatalog == nil || m.PendingImportChannels == nil {
		return nil
	}
	batches := slices.Collect(maps.Values(m.pendingGlobalStats()))
	if len(batches) == 0 {
		return nil
	}
	var reads errgroup.Group
	reads.SetLimit(max(1, Params.MetaStoreCfg.ReadConcurrency.GetAsInt()))
	for i, keys := range batches {
		reads.Go(func() error {
			batches[i] = m.readyGlobalStats(ctx, keys)
			return nil
		})
	}
	_ = reads.Wait()
	// Jobs pin their schema before allocating segments. A failed allocation can also leave
	// unowned placeholders. Snapshot live jobs once, outside the Global writer locks.
	importing := m.PendingImportChannels(ctx)
	var candidates []*SegmentInfo
	for _, ready := range batches {
		if len(ready) == 0 {
			continue
		}
		segments, changed, err := m.reconcileGlobalStats(ctx, ready, limit-len(candidates), importing.Contain(ready[0].VChannel))
		if changed {
			m.RecomputeDataView(ctx, ready[0].CollectionID)
		}
		if err != nil {
			mlog.Warn(ctx, "complete BM25 global stats", mlog.Err(err))
			continue
		}
		candidates = append(candidates, segments...)
	}
	return candidates
}

func (m *Meta) readyGlobalStats(ctx context.Context, keys []model.GlobalStatsKey) []model.GlobalStatsKey {
	channel := keys[0].VChannel
	base, err := m.StreamingNodeCatalog.GetVChannelBase(ctx, funcutil.ToPhysicalChannel(channel), channel)
	if err != nil {
		mlog.Warn(ctx, "read BM25 writer formats", mlog.Err(err))
		return nil
	}
	// The materializer waits for all earlier L1 commits before crossing a manual flush.
	ready := keys[:0]
	for _, key := range keys {
		for _, start := range base.GetGlobalStatsStarts() {
			if start.GetFieldId() != key.FieldID || start.GetFormat() != model.GlobalStatsFormatMap {
				continue
			}
			if tt := start.GetStartTimeTick(); tt > 0 && tt <= base.GetTransformMaterializedTimeTick() {
				ready = append(ready, key)
				break
			}
		}
	}
	return ready
}

// Check the same logical leaves used to compute DataView lacks, then publish the
// coverage boundary independently of consolidation. A segment is scheduled once for all fields.
func (m *Meta) reconcileGlobalStats(ctx context.Context, keys []model.GlobalStatsKey, limit int, publishing bool) ([]*SegmentInfo, bool, error) {
	collection, channel := keys[0].CollectionID, keys[0].VChannel
	defer m.globalStats.lockWriters(collection)()
	c := m.GetCollection(collection)
	if !c.IsCreated() || HasPendingTruncate(collection) || IsCollectionTruncating(c.Properties) {
		return nil, false, nil
	}
	var pending []*model.GlobalStatsInfo
	for _, key := range keys {
		info := m.globalStats.fieldInstances(collection, channel, key.FieldID)[key.GlobalID]
		if info != nil && info.CompleteVersion == 0 && typeutil.GetField(c.Schema, key.FieldID) != nil {
			pending = append(pending, info)
		}
	}
	if len(pending) == 0 {
		return nil, false, nil
	}
	partitions := typeutil.NewSet(c.Partitions...)
	incomplete := make(map[model.GlobalStatsKey]bool)
	var candidates []*SegmentInfo
	// Protected inputs still count as gaps, but must not consume the planning budget.
	if m.IsCollectionCompactionBlocked(collection) {
		limit = 0
	}
	m.groupMu.RLock()
	segments := m.Segments.store.GetSegmentsByChannel(channel)
	staged := m.stagedInSnapshotLocked(collection, segments)
	m.groupMu.RUnlock()
	s := &SegmentInfo{}
	for id, p := range segments {
		if len(candidates) >= limit && (publishing || len(incomplete) == len(pending)) {
			return candidates, false, nil
		}
		m.Segments.fill(s, p, m.Segments.dcStateOf(id))
		if s.GetCollectionID() != collection || s.GetState() == commonpb.SegmentState_Dropped || s.GetLevel() == datapb.SegmentLevel_L0 || !partitions.Contain(s.GetPartitionID()) {
			continue
		}
		if staged.Contain(id) {
			publishing = true
			continue
		}
		if !globalSealed(s) || s.GetNumOfRows() == 0 {
			continue
		}
		missing := false
		for _, info := range pending {
			if !m.globalStats.isMerged(info, s.GetID()) && (info.TruncateTT == 0 || SegmentEffectiveDmlTs(s.SegmentInfo) > info.TruncateTT) {
				incomplete[info.Key] = true
				missing = true
			}
		}
		if !missing || len(candidates) >= limit || s.IsCompacting || s.GetState() != commonpb.SegmentState_Flushed ||
			s.GetSchemaVersion() > c.Schema.GetVersion() || m.IsSegmentCompactionProtected(id) {
			continue
		}
		// A split replacement can persist its output before coverage and input retirement.
		if slices.ContainsFunc(s.GetCompactionFrom(), func(parentID int64) bool {
			parent := segments[parentID]
			return parent != nil && parent.GetState() != commonpb.SegmentState_Dropped
		}) {
			continue
		}
		candidates = append(candidates, s.ShadowClone())
	}
	if publishing {
		return candidates, false, nil
	}
	changed := false
	for _, info := range pending {
		if incomplete[info.Key] {
			continue
		}
		next := *info
		next.Version++
		next.CompleteVersion = next.Version
		ref := model.GlobalStatsRef{Key: info.Key, Version: next.Version}
		if err := m.Catalog.Update(ctx, metastore.SaveGlobalStatsVersion(ref), metastore.SaveGlobalStatsComplete(info.Key, next.Version)); err != nil {
			return nil, changed, err
		}
		unlock := m.globalStats.lockPublication(collection)
		m.globalStats.put(&next)
		unlock()
		changed = true
	}
	return candidates, changed, nil
}

// Without per-segment markers, accepting an uncovered new leaf would silently lose its statistics.
func (m *Meta) validateCompleteFlush(pack *UpdateSegmentPack) error {
	for id, segment := range pack.Segments {
		if !globalSealed(segment) || segment.GetNumOfRows() == 0 || segmentOwnerComplete(m.Segments.GetSegment(id)) {
			continue
		}
		update := pack.globalUpdate
		err := m.validateCompleteSegment(segment.SegmentInfo, func(field int64, format string) bool {
			return update != nil && update.OperationID == id && slices.ContainsFunc(update.Deltas, func(d model.GlobalStatsDelta) bool {
				return d.FieldID == field && d.Format == format
			})
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// Flush and import sort both produce a full segment, including explicit zero contributions.
func (m *Meta) validateCompleteSegment(segment *datapb.SegmentInfo, hasDiff func(int64, string) bool) error {
	for field, instances := range m.globalStats.fields(segment.GetCollectionID()) {
		if field.vchannel != segment.GetInsertChannel() {
			continue
		}
		current := instances.serving()
		if current.CompleteVersion == 0 || hasDiff(field.fieldID, current.Format) {
			continue
		}
		collection := m.GetCollection(segment.GetCollectionID())
		if !collection.IsCreated() || typeutil.GetField(collection.Schema, field.fieldID) == nil || !slices.Contains(collection.Partitions, segment.GetPartitionID()) {
			continue
		}
		// A channel can consume DROP FUNCTION before Coord publishes the new schema.
		if segment.GetSchemaVersion() > collection.Schema.GetVersion() {
			return merr.WrapErrServiceNotReadyMsg("waiting for collection %d schema version %d before sealing segment %d", segment.GetCollectionID(), segment.GetSchemaVersion(), segment.GetID())
		}
		return merr.WrapErrDataIntegrityMsg("missing BM25 stats for field %d segment %d", field.fieldID, segment.GetID())
	}
	return nil
}
